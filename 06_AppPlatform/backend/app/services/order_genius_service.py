"""Business logic for Order Genius — FOB resolution, matrix building, export."""

from __future__ import annotations

import io
import uuid as uuid_module
from calendar import monthrange
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session
from fastapi import HTTPException
from app.db.models import CountryTemplateFobPeriod, CountrySkuFobResolved, MaterialSkuMaster, MaterialLifecycle, MaterialReplacement

from app.infra import order_genius_repository as repo
from app.services.material_master_parser import parse_material_master_xlsx, _infer_interior_from_tail_code


def _infer_interior_from_bom(bom_template: str | None) -> str | None:
    """Try tail-code inference, returning interior name or None."""
    if not bom_template:
        return None
    result = _infer_interior_from_tail_code(bom_template)
    return result[0] if result else None
from app.services.order_genius_export_service import (
    generate_order_genius_excel,
    generate_order_genius_pi_excel,
)
from app.services.order_quantity_parser import (
    OrderQuantityImport,
    parse_order_quantity_xlsx,
)
from app.services.ordering_normalization import (
    normalize_brand,
    normalize_brand_text,
    resolve_material_brand,
)
from app.services.powertrain_normalizer import normalize_powertrain


def _extract_canonical_pt(sku: object) -> str:
    """Share BOM's saved-powertrain precedence with Matrix and option filters."""
    return repo._extract_canonical_powertrain(sku)


def _effective_colour_tier(sku: object) -> str | None:
    """Use the repository's saved-tier resolver for every pricing path."""
    return repo.resolve_effective_colour_tier(sku)


def _interior_by_template(skus: list[MaterialSkuMaster]) -> dict[str, str]:
    result: dict[str, str] = {}
    for sku in skus:
        template = sku.bom_template or ""
        interior = sku.interior_color_name or ""
        if template and interior and template not in result:
            result[template] = interior
    return result


def _effective_interior_name(
    sku: MaterialSkuMaster,
    interior_by_bom_template: dict[str, str],
) -> str | None:
    return (
        sku.interior_color_name
        or interior_by_bom_template.get(sku.bom_template or "")
        or _infer_interior_from_bom(sku.bom_template)
    )


# ── Upload orchestration ───────────────────────────────────────────────


def preview_parsed_upload(
    session: Session,
    parsed: dict,
    *,
    allowed_brands: set[str] | None,
) -> dict:
    """Compare parsed rows against existing DB to classify new/existing SKUs."""
    rows = parsed.get("rows", [])
    codes = [str(row.get("material_code") or "").strip() for row in rows]
    saved = repo.get_skus_by_material_codes_any_status(session, codes)
    existing_codes = {
        code for code, sku in saved.items()
        if allowed_brands is None or (sku.brand or "").strip().upper() in allowed_brands
    }
    existing_count = sum(code in existing_codes for code in codes)

    return {
        "total_rows": len(rows),
        "new_skus": len(rows) - existing_count,
        "existing_skus": existing_count,
        "sheet_names": parsed.get("sheet_names", []),
        "rows": rows,
        "warnings": parsed.get("warnings", []),
    }


def publish_baseline(
    session: Session,
    parsed: dict,
    source_file_name: str,
    source_file_hash: str | None,
    published_by: str,
    source_upload_id: UUID | None = None,
) -> dict:
    """Publish a new baseline: create version, insert SKUs, transition old ones.

    Steps:
    1. Create MaterialBaselineVersion
    2. Insert new active SKUs from parsed data
    3. Transition old SKUs (same material_code but from previous baseline) to historical
    4. Resolve FOB for all available countries
    """
    rows = parsed.get("rows", [])
    if not rows:
        raise ValueError("No rows to publish")

    # Determine baseline name
    existing_baselines = repo.list_baseline_versions(session, limit=1)
    version_num = len(existing_baselines) + 1 if existing_baselines else 1
    baseline_name = f"V{version_num}"

    # 1. Create baseline
    baseline = repo.create_baseline_version(
        session=session,
        source_file_name=source_file_name,
        source_file_hash=source_file_hash,
        baseline_name=baseline_name,
        published_by=published_by,
        source_upload_id=source_upload_id,
    )
    session.flush()  # get baseline_version_id

    # 2. Insert new SKUs (skip if already active with same data)
    from app.db.models import MaterialSkuMaster

    existing_codes = set(
        repo.get_sku_by_material_code_any_status(session, r.get("material_code", "")).material_code
        for r in rows if repo.get_sku_by_material_code_any_status(session, r.get("material_code", ""))
    )
    new_material_codes: list[str] = []
    new_skus: list[MaterialSkuMaster] = []
    for row in rows:
        mc = row.get("material_code", "")
        # Skip if already active — idempotent publish
        existing = repo.get_sku_by_material_code(session, mc)
        if existing:
            new_material_codes.append(mc)
            continue
        raw_colour_type = repo.clean_text(row.get("exterior_color_type"))
        saved_colour_tier = repo.clean_text(row.get("colour_tier")).lower()
        colour_tier = saved_colour_tier
        if colour_tier not in {"single", "dual", "special"}:
            raise ValueError(f"Colour tier is required for {mc}")
        sku = MaterialSkuMaster(
            material_sku_id=uuid_module.uuid4(),
            baseline_version_id=baseline.baseline_version_id,
            brand=row.get("brand", ""),
            model_code=row.get("model_code"),
            model_name=row.get("model_name", ""),
            powertrain=row.get("powertrain"),
            version=row.get("version", ""),
            exterior_color_name=row.get("exterior_color_name", ""),
            exterior_color_code=row.get("exterior_color_code", ""),
            exterior_color_type=raw_colour_type or "unknown",
            colour_code_confirmed=row.get("colour_code_confirmed", True),
            colour_tier=colour_tier,
            edition_tag=row.get("edition_tag"),
            interior_color_name=row.get("interior_color_name") or _infer_interior_from_bom(row.get("bom_template")),
            interior_colour_code=row.get("interior_colour_code"),
            interior_package=row.get("interior_package") or row.get("interior_color_name"),
            bom_template=row.get("bom_template"),
            material_code=mc,
            lifecycle_status="active",
            is_active=True,
            is_published=True,
            source_sheet_name=row.get("sheet_name"),
            source_row_number=row.get("row_index"),
            raw_payload_json=row,
        )
        new_skus.append(sku)
        new_material_codes.append(mc)

    repo.bulk_create_skus(session, new_skus)

    # 3. Transition old SKUs to historical
    transitioned = repo.transition_old_skus_to_historical(
        session, new_material_codes, baseline.baseline_version_id
    )

    session.flush()

    # 4. Resolve FOB — only for countries that have FOB data in the Excel.
    # Default: explicit_price_by_payment_term.
    # Excel FOB = final price for that country's payment term.
    # LC is a price dimension, NOT a global adjustment formula.
    fob_source_mode = "explicit_price_by_payment_term"
    countries = repo.list_country_payment_terms(session)
    fob_count = 0
    fob_skipped: set[str] = set()
    fob_resolved: set[str] = set()
    for country_pt in countries:
        any_for_country = False
        for sku in new_skus:
            try:
                _resolve_fob_for_sku(
                    session,
                    country_pt.country_code,
                    sku,
                    baseline.baseline_version_id,
                    fob_source_mode,
                )
                fob_count += 1
                any_for_country = True
            except (ValueError, KeyError):
                pass  # SKU has no FOB column for this country
        if any_for_country:
            fob_resolved.add(country_pt.country_code)
        else:
            fob_skipped.add(country_pt.country_code)

    return {
        "baseline_version_id": str(baseline.baseline_version_id),
        "baseline_name": baseline_name,
        "sku_count": len(new_skus),
        "fob_count": fob_count,
        "fob_source_mode": fob_source_mode,
        "fob_resolved_countries": sorted(fob_resolved),
        "fob_skipped_countries": sorted(fob_skipped),
        "tier_updates": 0,  # Import never reclassifies saved tiers from prices.
        "status": "published",
    }


# ── FOB Resolution ────────────────────────────────────────────────────


def _resolve_fob_for_sku(
    session: Session,
    country_code: str,
    sku: MaterialSkuMaster,
    baseline_version_id: UUID,
    fob_source_mode: str = "explicit_price_by_payment_term",
) -> CountrySkuFobResolved:
    """Resolve FOB for a country+SKU pair.

    Pricing model:
    - FOB is owned by the BOM template/material + country Single base.
    - Payment term is retained as settlement metadata only; it never selects or
      adjusts a price and payment_term_price_rule is not used here.
    - Colour surcharge applies only in uploaded_base_plus_colour mode.
    """
    from app.db.models import CountrySkuFobResolved
    from app.services.material_master_parser import _normalise_country_name

    country_pt = repo.get_country_payment_term(session, country_code)
    payment_term_code = country_pt.payment_term_code if country_pt else "TT"
    country_name = country_pt.country_name if country_pt else country_code

    # Look up country-specific FOB from parsed Excel data
    country_fobs: dict[str, float] = {}
    if sku.raw_payload_json:
        country_fobs = sku.raw_payload_json.get("country_fobs", {})

    # Match FOB by country code or normalised name
    uploaded_fob: float | None = None
    matched_col: str | None = None
    if country_code in country_fobs:
        uploaded_fob = country_fobs[country_code]
        matched_col = country_code
    else:
        for col_name, fob_val in country_fobs.items():
            if _normalise_country_name(col_name) in (
                country_name, country_code,
            ):
                uploaded_fob = fob_val
                matched_col = col_name
                break

    if uploaded_fob is None:
        # Check explicit fallback mapping (e.g. RO → HR)
        fallback_src = repo.get_country_fob_source_mapping(session, country_code)
        if fallback_src:
            # Try direct match first, then normalised name match
            uploaded_fob = country_fobs.get(fallback_src)
            if uploaded_fob is None:
                for col_name, fob_val in country_fobs.items():
                    if _normalise_country_name(col_name) in (
                        fallback_src,
                        _normalise_country_name(fallback_src),
                    ):
                        uploaded_fob = fob_val
                        break
            if uploaded_fob is not None:
                fob_source_country = fallback_src
            else:
                raise ValueError(
                    f"No FOB column for {country_code} or fallback "
                    f"{fallback_src} in SKU {sku.material_code}"
                )
        else:
            raise ValueError(
                f"No FOB column for {country_code} in SKU "
                f"{sku.material_code}"
            )

    uploaded_fob_eur = float(uploaded_fob)

    if fob_source_mode == "uploaded_base_plus_colour":
        # Excel FOB is base/single-colour — apply the resolved Dual/Special surcharge.
        # LC is NOT added here — it is already part of the uploaded FOB value.
        colour_tier = _effective_colour_tier(sku)
        decision = repo.resolve_colour_surcharge_for_sku(session, sku, colour_tier)
        if decision["status"] in {"missing_tier", "missing_rule"}:
            raise ValueError(
                f"Cannot resolve colour surcharge for {sku.material_code}: {decision['status']}"
            )
        colour_surcharge = float(decision["amount"] or 0.0)
        final_fob = uploaded_fob_eur + colour_surcharge
        fob_source_country = country_code
    else:
        # uploaded_final_fob or explicit_price_by_payment_term:
        # The uploaded FOB IS the final FOB for this country+payment_term.
        colour_surcharge = 0.0
        final_fob = uploaded_fob_eur
        fob_source_country = country_code

    fob = CountrySkuFobResolved(
        country_sku_fob_id=uuid_module.uuid4(),
        baseline_version_id=baseline_version_id,
        country_code=country_code,
        material_code=sku.material_code,
        payment_term_code=payment_term_code,
        base_fob_eur=(uploaded_fob_eur if fob_source_mode == "uploaded_base_plus_colour" else None),
        uploaded_fob_eur=uploaded_fob_eur,
        colour_surcharge_eur=(colour_surcharge or None if fob_source_mode == "uploaded_base_plus_colour" else None),
        final_fob_eur=final_fob,
        fob_source_country_code=fob_source_country,
        fob_source_mode=fob_source_mode,
        is_active=True,
    )
    return repo.upsert_fob_resolved(session, fob)


def _get_base_fob_from_sku(sku: MaterialSkuMaster) -> float:
    """Extract base FOB from raw_payload_json or use 0."""
    if sku.raw_payload_json:
        for key in ("base_fob_eur", "fob_eur", "final_fob_eur"):
            val = sku.raw_payload_json.get(key)
            if val is not None:
                try:
                    return float(val)
                except (TypeError, ValueError):
                    continue
    return 0.0


def resolve_fob_for_country(
    session: Session,
    country_code: str,
    material_code: str,
) -> dict | None:
    """Resolve (or re-resolve) FOB for a single country+SKU combination."""
    sku = repo.get_active_sku_by_code(session, material_code)
    if not sku:
        return None

    baseline = repo.get_latest_baseline(session)
    if not baseline:
        return None

    fob = _resolve_fob_for_sku(
        session, country_code, sku, baseline.baseline_version_id
    )
    return _fob_to_dict(fob)


def _fob_to_dict(fob: CountrySkuFobResolved) -> dict:
    return {
        "country_sku_fob_id": str(fob.country_sku_fob_id),
        "country_code": fob.country_code,
        "material_code": fob.material_code,
        "payment_term_code": fob.payment_term_code,
        "uploaded_fob_eur": (
            float(fob.uploaded_fob_eur) if fob.uploaded_fob_eur else None
        ),
        "final_fob_eur": float(fob.final_fob_eur),
        "fob_source_mode": fob.fob_source_mode,
        "fob_source_country_code": fob.fob_source_country_code,
        "remark": fob.remark,
    }


def get_fob_for_sku(
    session: Session, country_code: str, material_code: str
) -> dict | None:
    fob = repo.get_fob_for_country_sku(session, country_code, material_code)
    if not fob:
        return None
    return _fob_to_dict(fob)


# ── Matrix Building ───────────────────────────────────────────────────


def _list_matrix_candidate_skus(
    session: Session,
    brand: str | None = None,
    model_name: str | None = None,
    powertrain: str | None = None,
    version: str | None = None,
    colour: str | None = None,
    material_code_search: str | None = None,
    selection_date: date | None = None,
    include_historical: bool = False,
    allowed_brands: set[str] | None = None,
) -> list[MaterialSkuMaster]:
    normalized_brand = normalize_brand(brand) if brand else None
    normalized_model = normalize_brand_text(model_name) if model_name else None
    canonical_pt = normalize_powertrain(powertrain) if powertrain else None

    # Brand/model/powertrain are normalized in Python because legacy BOM rows can
    # still contain JEACOO and stale powertrain values.
    active_skus = (
        repo.list_skus_including_historical(
            session,
            allowed_brands=allowed_brands,
            version=version,
            exterior_color_code=colour,
            material_code_search=material_code_search,
        )
        if include_historical or selection_date is None
        else repo.list_active_skus(
            session,
            allowed_brands=allowed_brands,
            version=version,
            exterior_color_code=colour,
            material_code_search=material_code_search,
            target_date=selection_date,
        )
    )
    if not include_historical and selection_date is None:
        active_skus = [sku for sku in active_skus if repo.resolve_effective_lifecycle_status(sku, date.today()) != "historical"]
    if normalized_brand:
        active_skus = [
            sku for sku in active_skus
            if resolve_material_brand(sku.brand, sku.model_name, sku.bom_template) == normalized_brand
        ]
    if normalized_model:
        active_skus = [
            sku for sku in active_skus
            if normalize_brand_text(sku.model_name) == normalized_model
        ]
    if canonical_pt:
        active_skus = [sku for sku in active_skus if _extract_canonical_pt(sku) == canonical_pt]
    return active_skus


def _historical_sku_matches_matrix_filters(
    sku: MaterialSkuMaster,
    material_code: str,
    brand: str | None = None,
    model_name: str | None = None,
    powertrain: str | None = None,
    version: str | None = None,
    colour: str | None = None,
    material_code_search: str | None = None,
) -> bool:
    if brand and resolve_material_brand(sku.brand, sku.model_name, sku.bom_template) != normalize_brand(brand):
        return False
    if model_name and normalize_brand_text(sku.model_name) != normalize_brand_text(model_name):
        return False
    if version and sku.version != version:
        return False
    if colour and sku.exterior_color_code != colour:
        return False
    if powertrain and _extract_canonical_pt(sku) != normalize_powertrain(powertrain):
        return False
    if material_code_search and material_code_search.lower() not in material_code.lower():
        return False
    return True


def resolve_date_effective_fob(
    session: Session,
    country_code: str,
    sku: MaterialSkuMaster,
    selection_date: date | None,
    allow_historical_backfill: bool = False,
    default_colour_scopes: dict[str, list[str] | None] | None = None,
    *,
    periods: list[CountryTemplateFobPeriod] | None = None,
    colour_pricing: dict | None = None,
) -> tuple[float | None, dict | None, dict | None]:
    """Resolve one date using template lifecycle, country base and saved tier."""
    if selection_date is None or not sku.bom_template:
        return None, None, None
    lifecycle_status = repo.resolve_effective_lifecycle_status(sku, selection_date)
    lifecycle_override = lifecycle_status not in {"active", "phase_out"} and allow_historical_backfill
    if lifecycle_status not in {"active", "phase_out"} and not lifecycle_override:
        effective_from, effective_to = repo.get_lifecycle_dates(sku)
        reason = (
            f"Material is not active until {effective_from.isoformat()}"
            if lifecycle_status == "not_yet_active" and effective_from
            else f"Material expired on {effective_to.isoformat()}"
            if lifecycle_status == "historical" and effective_to
            else f"Material lifecycle is {lifecycle_status}"
        )
        evidence = {
            "selectionDate": selection_date.isoformat(),
            "status": lifecycle_status,
            "effectiveFrom": effective_from.isoformat() if effective_from else None,
            "effectiveTo": effective_to.isoformat() if effective_to else None,
        }
        return None, {
            "materialCode": sku.material_code,
            "countryCode": country_code,
            "status": "conflict",
            "reason": reason,
            "records": [],
        }, evidence
    try:
        period = repo.resolve_country_template_fob_period(
            session,
            country_code,
            sku.bom_template,
            selection_date,
            periods=periods,
        )
    except ValueError as exc:
        conflict = {
            "materialCode": sku.material_code,
            "countryCode": country_code,
            "status": "conflict",
            "reason": str(exc),
            "records": [],
        }
        return None, conflict, {"status": "conflict", "selectionDate": selection_date.isoformat()}
    if period is None:
        uses_periods = bool(periods) if periods is not None else repo.has_country_template_fob_periods(
            session, country_code, sku.bom_template,
        )
        if not uses_periods:
            if not repo.is_default_colour_released(session, country_code, sku, default_colour_scopes):
                return None, {"materialCode": sku.material_code, "countryCode": country_code,
                    "status": "conflict", "reason": "Colour is not released in the country default / 全局默认未释放此颜色",
                    "records": []}, {"status": "colour_not_released", "selectionDate": selection_date.isoformat()}
            return None, None, None
        evidence = {
            "selectionDate": selection_date.isoformat(),
            "status": "no_price",
        }
        return None, {
            "materialCode": sku.material_code,
            "countryCode": country_code,
            "status": "conflict",
            "reason": f"No FOB is available on {selection_date.isoformat()}",
            "records": [],
        }, evidence

    period_payload = {
        "periodId": str(period.country_template_fob_period_id),
        "selectionDate": selection_date.isoformat(),
        "validFrom": period.valid_from.isoformat(),
        "validTo": period.valid_to.isoformat() if period.valid_to else None,
        "baseFobEur": float(period.base_fob_eur),
        "status": "stopped" if float(period.base_fob_eur) == 0 else "matched",
        "lifecycleOverride": lifecycle_status if lifecycle_override else None,
    }
    if float(period.base_fob_eur) == 0:
        return None, None, period_payload
    if not repo.is_colour_released(period, sku):
        return None, {
            "materialCode": sku.material_code, "countryCode": country_code, "status": "conflict",
            "reason": "Colour is not released for this country/period / 该国家期间未释放此颜色",
            "records": [],
        }, {**period_payload, "status": "colour_not_released"}

    tier = repo.resolve_effective_colour_tier(sku)
    surcharge = colour_pricing if colour_pricing is not None else repo.resolve_colour_surcharge_for_sku(session, sku, tier)
    amount = surcharge.get("amount")
    if amount is None:
        reason = "Missing saved colour tier" if surcharge.get("status") == "missing_tier" else "Missing colour surcharge rule"
        conflict = {
            "materialCode": sku.material_code,
            "countryCode": country_code,
            "status": "conflict",
            "reason": reason,
            "records": [],
        }
        return None, conflict, {**period_payload, "status": str(surcharge.get("status") or "conflict")}
    period_payload["colourTier"] = tier
    period_payload["surchargeEur"] = float(amount)
    period_payload["surchargeSource"] = surcharge.get("source")
    return round(float(period.base_fob_eur) + float(amount), 2), None, period_payload


def resolve_month_effective_fob(
    session: Session, country_code: str, sku: MaterialSkuMaster, year: int, month: int,
    *, default_fob: CountrySkuFobResolved | None, periods: list[CountryTemplateFobPeriod], uses_periods: bool,
    colour_pricing: dict,
    include_historical: bool = False,
    as_of: date | None = None,
    default_colour_scopes: dict[str, list[str] | None] | None = None,
) -> dict:
    """One monthly planning price, with exact sale-day ranges. No today-based pricing."""
    start, end = date(year, month, 1), date(year, month, monthrange(year, month)[1])
    result = {"isEditable": False, "fobEur": None, "availableRanges": [], "requiresOrderDate": False, "reason": "", "status": "no_price"}
    today = as_of or date.today()
    historical = repo.resolve_effective_lifecycle_status(sku, today) == "historical"
    if historical and (not include_historical or (year, month) > (today.year, today.month)):
        result["reason"] = "Include historical materials for current/past orders; future use requires extending the template end date / 历史物料须明确启用补录，未来订单请延长模板截止日"
        return result
    effective_from, effective_to = repo.get_lifecycle_dates(sku)
    if not (historical and include_historical):
        start = max(start, effective_from or start)
        end = min(end, effective_to or end)
    if start > end:
        result["reason"] = "No sale day within the template lifecycle this month / 本月不在模板有效期内，请查看 BOM 日期"
        return result

    ranges: list[tuple[date, date]] = []
    priced_days: list[tuple[date, float]] = []
    if uses_periods:
        for period in periods:
            left, right = max(start, period.valid_from), min(end, period.valid_to or end)
            if left > right:
                continue
            if float(period.base_fob_eur) <= 0:
                result["status"] = "stopped"
                continue
            if not repo.is_colour_released(period, sku):
                result["status"] = "colour_not_released"
                continue
            ranges.append((left, right))
            priced_days.append((right, round(float(period.base_fob_eur), 2)))
        if not ranges:
            result["reason"] = "No country FOB for a released colour this month (gap, paused or colour not released); edit BOM Admin / 本月国家无价、停价或颜色未释放，请查看期间与色码范围"
            return result
    elif default_fob is not None and float(default_fob.final_fob_eur) > 0:
        if not repo.is_default_colour_released(session, country_code, sku, default_colour_scopes):
            result.update(status="colour_not_released", reason="Colour is not released in the country default / 全局默认未释放此颜色")
            return result
        ranges = [(start, end)]
    else:
        result["reason"] = "No positive Single base; save a country base in BOM Admin / 无有效基准，请保存国家基准价"
        return result

    if colour_pricing.get("amount") is None:
        result["reason"] = "Missing saved tier or surcharge rule; confirm the BOM tier/rule first / 缺档位或规则，请在 BOM Admin 确认"
        return result
    if uses_periods:
        # Planning uses the last released, priced day. PI lines resolve their actual order date.
        final = round(max(priced_days)[1] + float(colour_pricing["amount"]), 2)
    else:
        final = float(default_fob.final_fob_eur)

    merged: list[tuple[date, date]] = []
    for left, right in sorted(ranges):
        if merged and left <= merged[-1][1]:
            result.update(status="conflict", reason="Overlapping country FOB periods; review BOM Admin")
            return result
        if merged and (left - merged[-1][1]).days == 1:
            merged[-1] = (merged[-1][0], max(right, merged[-1][1]))
        else:
            merged.append((left, right))
    full_month = merged == [(date(year, month, 1), date(year, month, monthrange(year, month)[1]))]
    multiple_prices = len({base for _, base in priced_days}) > 1
    result.update({
        "status": "ready",
        "isEditable": True, "fobEur": final,
        "availableRanges": [{"from": left.isoformat(), "to": right.isoformat()} for left, right in merged],
        "requiresOrderDate": not full_month or multiple_prices,
        "reason": ("Available " + ", ".join(f"{left.isoformat()} – {right.isoformat()}" for left, right in merged)
                   + ("; plan uses last available FOB; choose the PI order date / 计划取月内最后有效价，PI 请选下单日" if multiple_prices else "")
                   + ("; choose an available orderDate for PI / PI 请选择有效下单日" if not full_month and not multiple_prices else "")),
    })
    return result


def build_material_timeline(
    session: Session, country_code: str, *, allowed_brands: set[str] | None,
    today: date | None = None,
) -> dict:
    """Read-only model/base projection; certificate dates never supply order dates."""
    today = today or date.today()
    skus = repo.list_all_material_skus_for_admin(session, allowed_brands=allowed_brands, limit=None)
    by_code = {sku.material_code: sku for sku in skus if sku.bom_template}
    colour_pricing = repo.resolve_colour_surcharges_for_skus(session, list(by_code.values()))
    default_scopes = repo.list_default_colour_scopes(session, country_code)
    fobs, conflicts = repo.list_fobs_for_country_material_codes(
        session, country_code, list(by_code), include_conflicts=True,
    )
    conflict_codes = {str(row["materialCode"]) for row in conflicts}
    periods = session.execute(select(CountryTemplateFobPeriod).where(
        CountryTemplateFobPeriod.country_code == country_code,
        CountryTemplateFobPeriod.status == "active",
        CountryTemplateFobPeriod.bom_template.in_({sku.bom_template for sku in by_code.values()}),
    )).scalars().all()
    schedules: dict[str, list[CountryTemplateFobPeriod]] = {}
    for period in periods:
        schedules.setdefault(period.bom_template, []).append(period)
    groups: dict[str, list[MaterialSkuMaster]] = {}
    for sku in by_code.values():
        groups.setdefault(sku.bom_template, []).append(sku)
    # A quote is the country-specific anchor, not an inferred model/name match.
    visible = {template for template, members in groups.items() if
               any(member.material_code in fobs or member.material_code in conflict_codes for member in members)
               or any(float(period.base_fob_eur) > 0 for period in schedules.get(template, []))}
    records = session.execute(select(MaterialLifecycle).where(
        MaterialLifecycle.country_code == country_code,
        MaterialLifecycle.material_code.in_(by_code),
    )).scalars().all()
    country_materials = set(fobs) | conflict_codes | {
        sku.material_code for sku in by_code.values()
        if any(float(period.base_fob_eur) > 0 for period in schedules.get(sku.bom_template, []))
    }
    country_materials.update(record.material_code for record in records)
    links: set[tuple[str, str]] = set()
    invalid_links: set[str] = set()
    targets: dict[str, dict[str, set[str]]] = {}
    for record in records:
        if not record.replaced_by_code:
            continue
        source = by_code[record.material_code]
        country_materials.add(source.material_code)
        target = by_code.get(record.replaced_by_code)
        if target is None or (source.brand or "").strip().upper() != (target.brand or "").strip().upper():
            invalid_links.add(source.bom_template)
        elif source.bom_template != target.bom_template:
            country_materials.add(target.material_code)
            targets.setdefault(source.bom_template, {}).setdefault(source.material_code, set()).add(target.bom_template)
        else:
            invalid_links.add(source.bom_template)
    for template, by_material in targets.items():
        successors = {target for values in by_material.values() for target in values}
        if len(successors) != 1 or set(by_material) != {sku.material_code for sku in groups[template] if sku.material_code in country_materials}:
            invalid_links.add(template)
        elif template not in invalid_links:
            links.add((template, next(iter(successors))))
    replacements = session.execute(select(MaterialReplacement)).scalars().all()
    replacement_notes: dict[str, str] = {}
    for record in replacements:
        source_members = groups.get(record.source_template, [])
        if not source_members or {sku.brand.strip().upper() for sku in source_members} != {record.brand}:
            continue
        # Explicit base maintenance supersedes the old SKU-level relation, including unlink.
        links = {(source, target) for source, target in links if source != record.source_template}
        invalid_links.discard(record.source_template)
        replacement_notes[record.source_template] = record.note or ""
        if record.target_template:
            target_members = groups.get(record.target_template, [])
            if target_members and {sku.brand.strip().upper() for sku in target_members} == {record.brand} and record.source_template != record.target_template:
                links.add((record.source_template, record.target_template))
            else:
                invalid_links.add(record.source_template)
    successors_by_template = dict(links)
    for template in successors_by_template:
        path: list[str] = []
        current = template
        while current in successors_by_template and current not in path:
            path.append(current)
            current = successors_by_template[current]
        if current in path:
            invalid_links.update(path[path.index(current):])
    links = {(source, target) for source, target in links if source not in invalid_links}
    # Only explicit records for this country can expand its quoted product scope.
    pending = list(visible)
    neighbours: dict[str, set[str]] = {}
    for source, target in links:
        neighbours.setdefault(source, set()).add(target)
        neighbours.setdefault(target, set()).add(source)
    while pending:
        for template in neighbours.get(pending.pop(), set()) - visible:
            visible.add(template)
            pending.append(template)
    nodes: list[dict] = []
    events: list[dict] = []
    for template in sorted(visible):
        members = [sku for sku in groups[template] if sku.material_code in country_materials]
        identities = {(sku.brand or "", sku.model_name or "", sku.version or "", _extract_canonical_pt(sku)) for sku in groups[template]}
        windows = {repo.get_lifecycle_dates(sku) for sku in groups[template]}
        statuses = {repo.resolve_effective_lifecycle_status(sku, today) for sku in groups[template]}
        issues = []
        metadata_conflict = len(identities) != 1 or len(windows) != 1 or len(statuses) != 1
        if metadata_conflict:
            issues.append("Conflicting base metadata/dates; review BOM / 基准物料信息或日期不一致，请核对 BOM")
        if template in invalid_links:
            issues.append("Replacement reference unavailable; review relation / 更替引用不可用，请核对关联")
        brand, model, version, powertrain = next(iter(identities)) if len(identities) == 1 else ("", "", "", "OTHER")
        first, last = next(iter(windows)) if len(windows) == 1 else (None, None)
        if first and last and first > last:
            metadata_conflict = True
            issues.append("Invalid order date window / 下单日期窗口无效")
        reference = max(today, first or today)
        ready = 0
        reasons: set[str] = set()
        for sku in members:
            if not sku.is_active:
                reasons.add("Archived material; not available for ordinary new orders / 已归档，不可普通下新单")
                continue
            if sku.material_code in conflict_codes:
                reasons.add("Conflicting country FOB; review BOM / 国家报价冲突，请核对 BOM")
                continue
            quote = resolve_month_effective_fob(
                session, country_code, sku, reference.year, reference.month,
                default_fob=fobs.get(sku.material_code), periods=schedules.get(template, []),
                uses_periods=bool(schedules.get(template)),
                colour_pricing=colour_pricing[sku.material_sku_id], default_colour_scopes=default_scopes,
            )
            if quote["isEditable"] and any(span["from"] <= reference.isoformat() <= span["to"] for span in quote["availableRanges"]):
                ready += 1
            else:
                reasons.add(quote["reason"] or "No country quote on reference date / 参考日无国家报价")
        node = {
            "bomTemplate": template, "brand": brand, "modelName": model or "Review BOM / 核对 BOM",
            "version": version, "powertrain": powertrain,
            "materialCodes": sorted(sku.material_code for sku in members),
            "lifecycleStatus": next(iter(statuses)) if len(statuses) == 1 else "review",
            "effectiveFrom": first.isoformat() if first else None,
            "effectiveTo": last.isoformat() if last else None,
            "notes": sorted({sku.remark.strip() for sku in members if sku.remark and sku.remark.strip()}
                            | ({replacement_notes[template]} if replacement_notes.get(template) else set())),
            "issues": issues, "quoteDate": reference.isoformat(),
            "quotedSkuCount": ready if not metadata_conflict else 0,
            "quoteReasons": sorted(reasons),
        }
        nodes.append(node)
        if not metadata_conflict:
            for kind, day in (("start", first), ("end", last)):
                if day and today - timedelta(days=30) <= day <= today + timedelta(days=30):
                    events.append({"bomTemplate": template, "kind": kind, "date": day.isoformat()})
    return {
        "countryCode": country_code, "today": today.isoformat(),
        "windowFrom": (today - timedelta(days=30)).isoformat(),
        "windowTo": (today + timedelta(days=30)).isoformat(),
        "nodes": nodes,
        "links": [{"from": source, "to": target, "note": replacement_notes.get(source, "")} for source, target in sorted(links) if source in visible and target in visible],
        "events": sorted(events, key=lambda event: (event["date"], event["bomTemplate"], event["kind"])),
    }


def _historical_surcharge_review(
    session: Session,
    sku: MaterialSkuMaster,
    fob: CountrySkuFobResolved | None,
    fob_period: dict | None,
    colour_pricing: dict | None = None,
) -> dict:
    tier = repo.resolve_effective_colour_tier(sku)
    resolved = colour_pricing if colour_pricing is not None else repo.resolve_colour_surcharge_for_sku(session, sku, tier)
    current_amount = resolved.get("amount")
    saved_amount = float(fob.colour_surcharge_eur) if fob and fob.colour_surcharge_eur is not None else None
    if tier == "single" and saved_amount is None:
        saved_amount = 0.0
    if fob_period and fob_period.get("surchargeEur") is not None:
        current_amount = float(fob_period["surchargeEur"])
    if current_amount is None:
        status = "missing_rule"
    elif saved_amount is None:
        status = "missing_evidence"
    elif round(saved_amount, 2) != round(float(current_amount), 2):
        status = "changed"
    else:
        status = "matched"
    return {
        "status": status,
        "savedSurchargeEur": saved_amount,
        "currentSurchargeEur": float(current_amount) if current_amount is not None else None,
        "currentSource": resolved.get("source"),
        "requiresConfirmation": status != "matched",
    }


def _build_matrix_for_country(
    session: Session,
    country_code: str,
    year: int,
    active_skus: list[MaterialSkuMaster],
    brand: str | None = None,
    model_name: str | None = None,
    powertrain: str | None = None,
    version: str | None = None,
    colour: str | None = None,
    material_code_search: str | None = None,
    selection_date: date | None = None,
    include_historical: bool = False,
    allowed_brands: set[str] | None = None,
) -> dict:
    # Get country payment term valid for this order year
    order_month_hint = f"{year}-01"  # use January of the order year
    country_pt = repo.get_country_payment_term(session, country_code, order_month_hint)
    payment_term_code = country_pt.payment_term_code if country_pt else None
    country_name = country_pt.country_name if country_pt else None

    # Get FOB for these SKUs in one round trip. Payment term is metadata-only
    # in the current repository rule, matching get_fob_for_country_sku.
    fob_map, fob_conflicts = repo.list_fobs_for_country_material_codes(
        session,
        country_code,
        [sku.material_code for sku in active_skus],
        payment_term_code,
        include_conflicts=True,
    )
    conflict_codes = {str(item["materialCode"]) for item in fob_conflicts}

    default_scopes = repo.list_default_colour_scopes(session, country_code)
    colour_pricing_by_sku = repo.resolve_colour_surcharges_for_skus(session, active_skus)
    periods_by_template: dict[str, list[CountryTemplateFobPeriod]] = {}
    for period in repo.list_country_template_fob_periods(session, country_code):
        periods_by_template.setdefault(period.bom_template, []).append(period)

    # Keep unresolved groups visible with no price so normal rows remain usable.
    dated_fob_by_material = {
        sku.material_code: resolve_date_effective_fob(
            session,
            country_code,
            sku,
            selection_date,
            default_colour_scopes=default_scopes,
            periods=periods_by_template.get(sku.bom_template, []),
            colour_pricing=colour_pricing_by_sku[sku.material_sku_id],
            allow_historical_backfill=(
                include_historical
                and repo.resolve_effective_lifecycle_status(sku, date.today()) == "historical"
            ),
        )
        for sku in active_skus
    }
    # A country schedule can supply a price without an old undated SKU price.
    schedules = {}
    for sku in active_skus:
        if sku.bom_template not in schedules:
            schedules[sku.bom_template] = (
                periods_by_template.get(sku.bom_template, []),
                bool(periods_by_template.get(sku.bom_template)),
            )
    # Load saved records before hiding unpriced materials; history is not a quote.
    all_quantities = repo.list_quantities_for_country_year(session, country_code, year)
    quantity_codes = {quantity.material_code for quantity in all_quantities}
    skus_with_fob = [
        sku for sku in active_skus
        if sku.material_code in fob_map
        or sku.material_code in quantity_codes
        or sku.material_code in conflict_codes
        or dated_fob_by_material[sku.material_code][2] is not None
        or schedules[sku.bom_template][1]
        or (
            include_historical
            and repo.resolve_effective_lifecycle_status(sku, date.today()) == "historical"
        )
    ]

    # Get quantities for this country+year
    qty_map: dict[tuple[str, int], OrderQuantityCell] = {}
    for q in all_quantities:
        qty_map[(q.material_code, q.order_month)] = q

    # Default mode retains old historical rows that already contain quantities.
    # Explicit backfill mode already receives all current-baseline SKUs above.
    historical_codes = [] if include_historical else repo.list_historical_skus_with_quantity(
        session, country_code, year
    )
    historical_skus = repo.get_skus_by_material_codes_any_status(
        session,
        historical_codes,
    )
    if allowed_brands is not None:
        historical_skus = {code: sku for code, sku in historical_skus.items()
                           if str(sku.brand or "").strip().upper() in allowed_brands}
        historical_codes = list(historical_skus)
    colour_pricing_by_sku.update(repo.resolve_colour_surcharges_for_skus(session, list(historical_skus.values())))
    matrix_interior_by_template = _interior_by_template(
        active_skus + list(historical_skus.values())
    )
    colour_standards = repo.list_persistent_colour_standard_map(session)
    historical_fob_map, historical_fob_conflicts = repo.list_fobs_for_country_material_codes(
        session,
        country_code,
        historical_codes,
        payment_term_code,
        include_conflicts=True,
    )
    fob_conflicts.extend(historical_fob_conflicts)

    # Build rows
    rows = []
    for sku in skus_with_fob:
        fob = fob_map.get(sku.material_code)
        conflict = next(
            (item for item in fob_conflicts if item["materialCode"] == sku.material_code),
            None,
        )
        dated_fob, dated_conflict, fob_period = dated_fob_by_material[sku.material_code]
        if fob_period is not None:
            conflict = dated_conflict
            if dated_conflict is not None:
                fob_conflicts.append(dated_conflict)
        display_colour_name, display_colour_hex = repo.resolve_colour_display_values(
            sku,
            colour_standards,
        )
        row_months: dict[str, dict] = {}
        row_ttl = 0
        colour_pricing = colour_pricing_by_sku[sku.material_sku_id]
        for month in range(1, 13):
            cell = qty_map.get((sku.material_code, month))
            qty = cell.quantity if cell else 0
            row_ttl += qty
            periods, uses_periods = schedules[sku.bom_template]
            availability = resolve_month_effective_fob(
                session, country_code, sku, year, month, default_fob=fob,
                periods=periods, uses_periods=uses_periods, include_historical=include_historical,
                colour_pricing=colour_pricing, default_colour_scopes=default_scopes,
            )
            row_months[str(month)] = {
                **availability,
                "quantity": qty,
                "rowVersion": cell.row_version if cell else 1,
            }

        lifecycle_status = repo.resolve_effective_lifecycle_status(
            sku,
            selection_date or date.today(),
        )
        historical_backfill = (
            repo.resolve_effective_lifecycle_status(sku, date.today()) == "historical"
        )
        historical_surcharge_review = (
            _historical_surcharge_review(session, sku, fob, fob_period, colour_pricing)
            if historical_backfill
            else None
        )
        rows.append({
            "materialCode": sku.material_code,
            "bomTemplate": sku.bom_template,
            "brand": resolve_material_brand(sku.brand, sku.model_name, sku.bom_template),
            "modelName": normalize_brand_text(sku.model_name),
            "version": sku.version,
            "colour": display_colour_name,
            "colourCode": sku.exterior_color_code,
            "colourType": sku.exterior_color_type,
            "colourTier": _effective_colour_tier(sku),
            "colourHex": display_colour_hex,
            "interiorColorName": _effective_interior_name(sku, matrix_interior_by_template),
            "interiorColourCode": sku.interior_colour_code,
            "interiorPackage": sku.interior_package,
            "editionTag": sku.edition_tag,
            "powertrain": _extract_canonical_pt(sku),
            "fobEur": dated_fob if fob_period is not None else (float(fob.final_fob_eur) if fob else None),
            "fobPeriod": fob_period,
            "lifecycleStatus": "historical" if historical_backfill else lifecycle_status,
            "fobConflict": conflict,
            "editable": any(cell["isEditable"] for cell in row_months.values()) and (not historical_backfill or include_historical),
            "displayStyle": "strikethrough" if historical_backfill else None,
            "historicalBackfill": historical_backfill,
            "priceSource": (
                "dated_period" if fob_period is not None
                else "undated_default" if fob is not None
                else "missing"
            ),
            "historicalSurchargeReview": historical_surcharge_review,
            "remark": sku.remark,
            "effectiveFrom": repo.get_lifecycle_dates(sku)[0].isoformat() if repo.get_lifecycle_dates(sku)[0] else None,
            "effectiveTo": repo.get_lifecycle_dates(sku)[1].isoformat() if repo.get_lifecycle_dates(sku)[1] else None,
            "months": row_months,
            "ttl": row_ttl,
        })

    # Add historical rows with quantity data (respect brand/model/version/colour filters)
    for mc in historical_codes:
        if mc in fob_map or mc in {str(item["materialCode"]) for item in historical_fob_conflicts}:
            continue  # already included as active
        hist_sku = historical_skus.get(mc)
        if not hist_sku:
            continue
        # Apply filters to historical rows too
        if not _historical_sku_matches_matrix_filters(
            hist_sku,
            mc,
            brand=brand,
            model_name=model_name,
            powertrain=powertrain,
            version=version,
            colour=colour,
            material_code_search=material_code_search,
        ):
            continue
        fob = historical_fob_map.get(mc)
        conflict = next(
            (item for item in historical_fob_conflicts if item["materialCode"] == mc),
            None,
        )
        dated_fob, dated_conflict, fob_period = resolve_date_effective_fob(
            session, country_code, hist_sku, selection_date,
            periods=periods_by_template.get(hist_sku.bom_template, []),
            colour_pricing=colour_pricing_by_sku[hist_sku.material_sku_id],
        )
        if fob_period is not None:
            conflict = dated_conflict
            if dated_conflict is not None:
                fob_conflicts.append(dated_conflict)
        display_colour_name, display_colour_hex = repo.resolve_colour_display_values(
            hist_sku,
            colour_standards,
        )

        row_months: dict[str, dict] = {}
        row_ttl = 0
        has_any = False
        for month in range(1, 13):
            cell = qty_map.get((mc, month))
            qty = cell.quantity if cell else 0
            if qty > 0:
                has_any = True
            row_ttl += qty
            row_months[str(month)] = {
                "quantity": qty,
                "isEditable": False,
                "rowVersion": cell.row_version if cell else 1,
            }

        if has_any or row_ttl > 0:
            rows.append({
                "materialCode": mc,
                "bomTemplate": hist_sku.bom_template,
                "brand": resolve_material_brand(hist_sku.brand, hist_sku.model_name, hist_sku.bom_template),
                "modelName": normalize_brand_text(hist_sku.model_name),
                "version": hist_sku.version,
                "colour": display_colour_name,
                "colourCode": hist_sku.exterior_color_code,
                "colourType": hist_sku.exterior_color_type,
                "colourTier": _effective_colour_tier(hist_sku),
                "colourHex": display_colour_hex,
                "interiorColorName": _effective_interior_name(hist_sku, matrix_interior_by_template),
                "interiorColourCode": hist_sku.interior_colour_code,
                "interiorPackage": hist_sku.interior_package,
                "editionTag": hist_sku.edition_tag,
                "powertrain": _extract_canonical_pt(hist_sku),
                "fobEur": dated_fob if fob_period is not None else (float(fob.final_fob_eur) if fob else None),
                "fobPeriod": fob_period,
                "lifecycleStatus": (
                    repo.resolve_effective_lifecycle_status(
                        hist_sku,
                        selection_date or date.today(),
                    )
                    if any(repo.get_lifecycle_dates(hist_sku))
                    else "historical"
                ),
                "fobConflict": conflict,
                "editable": False,
                "displayStyle": "strikethrough",
                "remark": hist_sku.remark,
                "effectiveFrom": repo.get_lifecycle_dates(hist_sku)[0].isoformat() if repo.get_lifecycle_dates(hist_sku)[0] else None,
                "effectiveTo": repo.get_lifecycle_dates(hist_sku)[1].isoformat() if repo.get_lifecycle_dates(hist_sku)[1] else None,
                "months": row_months,
                "ttl": row_ttl,
            })

    return {
        "countryCode": country_code,
        "countryName": country_name,
        "paymentTermCode": payment_term_code,
        "year": year,
        "selectionDate": selection_date.isoformat() if selection_date else None,
        "rows": rows,
        "totalRows": len(rows),
        "fobConflicts": fob_conflicts,
    }


def build_matrix(
    session: Session,
    country_code: str,
    year: int,
    brand: str | None = None,
    model_name: str | None = None,
    powertrain: str | None = None,
    version: str | None = None,
    colour: str | None = None,
    material_code_search: str | None = None,
    selection_date: date | None = None,
    include_historical: bool = False,
    allowed_brands: set[str] | None = None,
) -> dict:
    """Build the Order Genius matrix for a country+year.

    Returns rows with Model, Version, Colour, Material Code, FOB, Jan-Dec, TTL.
    """
    active_skus = _list_matrix_candidate_skus(
        session,
        allowed_brands=allowed_brands,
        brand=brand,
        model_name=model_name,
        powertrain=powertrain,
        version=version,
        colour=colour,
        material_code_search=material_code_search,
        selection_date=selection_date,
        include_historical=include_historical,
    )
    return _build_matrix_for_country(
        session,
        allowed_brands=allowed_brands,
        country_code=country_code,
        year=year,
        active_skus=active_skus,
        brand=brand,
        model_name=model_name,
        powertrain=powertrain,
        version=version,
        colour=colour,
        material_code_search=material_code_search,
        selection_date=selection_date,
        include_historical=include_historical,
    )


def build_monthly_invoice_plan(session: Session, country_code: str, year: int, month: int,
                               *, allowed_brands: set[str] | None) -> dict:
    """Read the full positive monthly plan; never create PI/vehicles or reserve quantity."""
    if not 2000 <= year <= 2100 or not 1 <= month <= 12:
        raise ValueError("Choose a valid year/month / 请选择有效年月")
    matrix = build_matrix(session, country_code, year, include_historical=True, allowed_brands=allowed_brands)
    lines = []
    for row in matrix["rows"]:
        cell = row["months"][str(month)]
        quantity = cell["quantity"]
        if quantity <= 0:
            continue
        if not cell["isEditable"] or cell["fobEur"] is None or cell["fobEur"] <= 0:
            raise ValueError(f"{row['materialCode']}: {cell['reason']} / 月计划存在无有效报价的非零数量，请先核对")
        lines.append({**row, "quantity": quantity, "fobEur": cell["fobEur"],
                      "exteriorColorName": row["colour"], "exteriorColorCode": row["colourCode"]})
    if not lines:
        raise ValueError("No positive monthly quantities / 当前国家及月份没有非零月计划数量")
    return {"country": country_code, "month": f"{year:04d}-{month:02d}", "lines": lines}


def build_matrix_batch(
    session: Session,
    country_codes: list[str],
    year: int,
    brand: str | None = None,
    model_name: str | None = None,
    powertrain: str | None = None,
    version: str | None = None,
    colour: str | None = None,
    material_code_search: str | None = None,
    selection_date: date | None = None,
    include_historical: bool = False,
    allowed_brands: set[str] | None = None,
) -> dict[str, dict]:
    """Build matrices for many countries while reusing the filtered SKU set."""
    active_skus = _list_matrix_candidate_skus(
        session,
        allowed_brands=allowed_brands,
        brand=brand,
        model_name=model_name,
        powertrain=powertrain,
        version=version,
        colour=colour,
        material_code_search=material_code_search,
        selection_date=selection_date,
        include_historical=include_historical,
    )
    return {
        country_code: _build_matrix_for_country(
            session,
            allowed_brands=allowed_brands,
            country_code=country_code,
            year=year,
            active_skus=active_skus,
            brand=brand,
            model_name=model_name,
            powertrain=powertrain,
            version=version,
            colour=colour,
            material_code_search=material_code_search,
            selection_date=selection_date,
            include_historical=include_historical,
        )
        for country_code in country_codes
    }


def build_options(
    session: Session,
    country_code: str,
    brand: str | None = None,
    model_name: str | None = None,
    powertrain: str | None = None,
    version: str | None = None,
    colour: str | None = None,
    allowed_brands: set[str] | None = None,
) -> dict:
    """Build cascading filter options for the Order Genius page.

    Only includes SKUs that have resolved FOB for the given country.
    """
    country_pt = repo.get_country_payment_term(session, country_code)
    pt_code = country_pt.payment_term_code if country_pt else None
    fob_codes = repo.list_active_fob_material_codes(
        session, country_code, pt_code,
    )

    normalized_brand = normalize_brand(brand) if brand else None
    normalized_model = normalize_brand_text(model_name) if model_name else None

    # Get all active SKUs for this country (filtered by FOB availability).
    # Brand/model/powertrain are filtered after normalization so old JEACOO rows stay visible.
    all_active = repo.list_active_skus(session, version=version, allowed_brands=allowed_brands)
    skus = [s for s in all_active if s.material_code in fob_codes]
    if normalized_brand:
        skus = [s for s in skus if resolve_material_brand(s.brand, s.model_name, s.bom_template) == normalized_brand]
    if normalized_model:
        skus = [s for s in skus if normalize_brand_text(s.model_name) == normalized_model]

    # Filter by the saved powertrain, never by the model name.
    if powertrain:
        skus = [s for s in skus if _extract_canonical_pt(s) == normalize_powertrain(powertrain)]

    # Collect distinct values from the filtered skus
    brands = sorted(set(
        resolve_material_brand(s.brand, s.model_name, s.bom_template)
        for s in skus
        if resolve_material_brand(s.brand, s.model_name, s.bom_template)
    ))
    if normalized_brand:
        models = sorted(set(
            normalize_brand_text(s.model_name)
            for s in skus
            if resolve_material_brand(s.brand, s.model_name, s.bom_template) == normalized_brand and normalize_brand_text(s.model_name)
        ))
    else:
        models = sorted(set(
            normalize_brand_text(s.model_name)
            for s in skus
            if normalize_brand_text(s.model_name)
        ))

    if normalized_model:
        pts = sorted(set(
            _extract_canonical_pt(s) for s in skus
            if normalize_brand_text(s.model_name) == normalized_model
        ))
    elif normalized_brand:
        pts = sorted(set(
            _extract_canonical_pt(s) for s in skus
            if resolve_material_brand(s.brand, s.model_name, s.bom_template) == normalized_brand
        ))
    else:
        pts = sorted(set(
            _extract_canonical_pt(s) for s in skus
        ))

    pts = [pt for pt in pts if pt]

    if version:
        vers = sorted(set(s.version for s in skus))
    elif brand or model_name:
        # Cascade: versions filtered by upstream selections
        filtered = skus
        if normalized_brand:
            filtered = [s for s in filtered if resolve_material_brand(s.brand, s.model_name, s.bom_template) == normalized_brand]
        if normalized_model:
            filtered = [s for s in filtered if normalize_brand_text(s.model_name) == normalized_model]
        vers = sorted(set(s.version for s in filtered))
    else:
        vers = sorted(set(s.version for s in skus))

    # Cascade colours: filtered by all upstream selections
    colour_source = skus
    if normalized_brand:
        colour_source = [s for s in colour_source if resolve_material_brand(s.brand, s.model_name, s.bom_template) == normalized_brand]
    if normalized_model:
        colour_source = [s for s in colour_source if normalize_brand_text(s.model_name) == normalized_model]
    if powertrain:
        canonical_pt = normalize_powertrain(powertrain)
        colour_source = [s for s in colour_source if _extract_canonical_pt(s) == canonical_pt]
    if version:
        colour_source = [s for s in colour_source if s.version == version]
    colours = sorted(set(s.exterior_color_name for s in colour_source))
    material_codes = sorted(set(s.material_code for s in skus))

    return {
        "countryCode": country_code,
        "paymentTermCode": (
            country_pt.payment_term_code if country_pt else None
        ),
        "brands": brands,
        "models": models,
        "powertrains": pts,
        "versions": vers,
        "colours": colours,
        "materialCodes": material_codes,
    }


# ── Quantity & Remark Updates ─────────────────────────────────────────


def update_quantity_cell(
    session: Session,
    country_code: str,
    order_year: int,
    order_month: int,
    material_code: str,
    quantity: int,
    updated_by: str,
    expected_version: int,
    include_historical: bool = False,
    expected_allocated_quantity: int | None = None,
) -> dict:
    """Save a monthly quantity cell, with explicit current/past Historical opt-in."""
    # The same cell lock is used by PI creation; a new batch never rebases silently.
    existing = repo.get_quantity_cell(session, country_code, order_year, order_month, material_code, for_update=True)
    location = {"country": country_code, "materialCode": material_code, "month": f"{order_year}-{order_month:02d}"}
    if expected_allocated_quantity is not None:
        if type(expected_allocated_quantity) is not int or expected_allocated_quantity < 0 or type(quantity) is not int or quantity < 0:
            raise ValueError("Enter non-negative whole units / 请填写非负整数台数")
        from app.services.order_genius_vehicle_service import get_order_matrix_allocation_plan
        plan = get_order_matrix_allocation_plan(session, country_code, order_year, order_month)
        line = next((row for row in plan["lineItems"] if row["materialCode"] == material_code), {})
        allocated = int(line.get("generatedQuantity", 0))
        if allocated != expected_allocated_quantity or (existing and existing.row_version != expected_version):
            raise HTTPException(409, detail={"code": "quantity_conflict", **location,
                "message": f"Batch baseline changed: total {existing.quantity if existing else 0}, in PI {allocated}, requested remainder {quantity}. / 批次基数已变：月总量{existing.quantity if existing else 0}、已入PI {allocated}、本次余量{quantity}。",
                "suggestion": "Review the latest allocation, then explicitly save your retained remainder again. / 请核对最新占用，再明确重存保留的余量；未自动重试。"})
        quantity += allocated
    sku = repo.get_current_baseline_sku_by_code(session, material_code)
    if not sku:
        raise ValueError("Material code not found.")
    lifecycle_status = repo.resolve_effective_lifecycle_status(sku, date.today())
    if lifecycle_status == "historical":
        if not include_historical:
            raise ValueError("Historical material requires explicit includeHistorical confirmation.")
        current_month = (date.today().year, date.today().month)
        if (order_year, order_month) > current_month:
            raise ValueError(
                "Historical material cannot be used for a future month; extend the BOM template end date first."
            )
    # The selected month is planning time; today is only the Historical opt-in boundary.
    fob = repo.get_fob_for_country_sku(session, country_code, material_code)
    availability = resolve_month_effective_fob(
        session, country_code, sku, order_year, order_month, default_fob=fob,
        periods=repo.list_country_template_fob_periods(session, country_code, sku.bom_template),
        uses_periods=repo.has_country_template_fob_periods(session, country_code, sku.bom_template),
        include_historical=include_historical,
        colour_pricing=repo.resolve_colour_surcharge_for_sku(session, sku, repo.resolve_effective_colour_tier(sku)),
    )
    if not availability["isEditable"]:
        raise ValueError(availability["reason"])
    fob_eur = availability["fobEur"]

    cell = repo.upsert_quantity_cell(
        session=session,
        country_code=country_code,
        order_year=order_year,
        order_month=order_month,
        material_code=material_code,
        quantity=quantity,
        fob_eur=fob_eur,
        updated_by=updated_by,
        expected_version=expected_version,
    )

    if cell is None:
        raise ValueError("Concurrent update conflict — refresh and try again.")

    return {
        "order_quantity_cell_id": str(cell.order_quantity_cell_id),
        "country_code": cell.country_code,
        "order_year": cell.order_year,
        "order_month": cell.order_month,
        "material_code": cell.material_code,
        "quantity": cell.quantity,
        "fob_eur": float(cell.fob_eur),
        "row_version": cell.row_version,
    }


def update_remark(
    session: Session,
    material_code: str,
    remark: str,
    changed_by: str,
    expected_version: int,
) -> dict:
    """Update SKU remark and create history entry."""
    sku = repo.get_sku_by_material_code_any_status(session, material_code)
    if not sku:
        raise ValueError("Material code not found.")

    old_remark = sku.remark
    success = repo.update_sku_remark(
        session, sku.material_sku_id, remark, expected_version
    )
    if not success:
        raise ValueError("Concurrent update conflict — refresh and try again.")

    repo.add_remark_history(
        session, material_code, old_remark, remark, changed_by
    )

    return {
        "material_code": material_code,
        "remark": remark,
        "row_version": expected_version + 1,
    }


# ── Export ─────────────────────────────────────────────────────────────


def prepare_bom_export_rows(session: Session, items: list[dict], countries: list[str], reference_date: date,
                            *, whole_month: bool = False, order_list: bool = False) -> list[dict]:
    """Project saved and month prices through the existing sale-day resolver."""
    skus = {sku.material_code: sku for sku in repo.list_all_material_skus_for_admin(session, limit=None)}
    periods = session.execute(select(CountryTemplateFobPeriod).where(
        CountryTemplateFobPeriod.bom_template.in_({item["bomTemplate"] for item in items}),
        CountryTemplateFobPeriod.country_code.in_(countries), CountryTemplateFobPeriod.status == "active",
    )).scalars().all()
    schedules: dict[tuple[str, str], list[CountryTemplateFobPeriod]] = {}
    for period in periods:
        schedules.setdefault((period.country_code, period.bom_template), []).append(period)
    fobs = {country: repo.list_fobs_for_country_material_codes(
        session, country, [item["materialCode"] for item in items], include_conflicts=True,
    )[0] for country in countries}
    default_scopes = {country: repo.list_default_colour_scopes(session, country) for country in countries}
    result = []
    for item in items:
        sku = skus[item["materialCode"]]
        # Order forms must respect the actual sale window, not historical backfill.
        as_of = reference_date
        if order_list:
            _, final_day = repo.get_lifecycle_dates(sku)
            if final_day and reference_date.replace(day=1) <= final_day < reference_date:
                as_of = final_day
        lifecycle = repo.resolve_effective_lifecycle_status(sku, as_of)
        if order_list and lifecycle not in {"active", "phase_out"}:
            continue
        prices = {}
        for country in countries:
            schedule = schedules.get((country, sku.bom_template), [])
            current = next((period for period in schedule if period.valid_from <= reference_date
                            and (period.valid_to is None or period.valid_to >= reference_date)), None)
            if not whole_month and current is not None and (float(current.base_fob_eur) <= 0 or not repo.is_colour_released(current, sku)):
                continue
            saved = fobs[country].get(sku.material_code)
            quote = resolve_month_effective_fob(
                session, country, sku, reference_date.year, reference_date.month,
                default_fob=saved, periods=[current] if not whole_month and current else schedule, uses_periods=bool(schedule),
                colour_pricing=item["colourPricing"], include_historical=lifecycle == "historical", as_of=as_of,
                default_colour_scopes=default_scopes[country],
            )
            historical = lifecycle == "historical"
            if historical and not quote["isEditable"] and quote["status"] in {"stopped", "colour_not_released"}:
                continue
            if not historical and (lifecycle not in {"active", "phase_out"} or not quote["isEditable"]
                                   or (not whole_month and not any(r["from"] <= reference_date.isoformat() <= r["to"] for r in quote["availableRanges"]))):
                continue
            default = float(saved.final_fob_eur) if saved is not None and float(saved.final_fob_eur) > 0 else None
            month = quote["fobEur"] if quote["isEditable"] else None
            if default is None and month is None:
                continue
            prices[country] = {"savedFobEur": default, "monthFobEur": month,
                               "status": "historical" if historical else "ready",
                               "availableRanges": quote["availableRanges"]}
        result.append({**item, "lifecycleStatus": lifecycle, "exportPricesByCountry": prices, "exportWholeMonth": whole_month})
    return result


def export_matrix(
    session: Session,
    country_code: str,
    year: int,
    include_historical_with_quantity: bool = True,
    brand: str | None = None,
    model_name: str | None = None,
    powertrain: str | None = None,
    version: str | None = None,
    colour: str | None = None,
    material_code_search: str | None = None,
    selected_month: int | None = None,
    hide_empty_rows: bool = False,
    quantities_only: bool = False,
    selection_date: date | None = None,
    allowed_brands: set[str] | None = None,
) -> io.BytesIO:
    """Generate the Order Genius Excel workbook."""
    matrix = build_matrix(session, country_code, year,
                          brand=brand, model_name=model_name,
                          powertrain=powertrain, version=version, colour=colour,
                          material_code_search=material_code_search,
                          selection_date=selection_date, allowed_brands=allowed_brands)
    if matrix.get("fobConflicts"):
        conflicts = ", ".join(
            f"{item['materialCode']}/{item['countryCode']}"
            for item in matrix["fobConflicts"][:5]
        )
        raise ValueError(
            f"Export blocked: confirm BOM Admin Single FOB for {conflicts}"
        )
    rows = matrix["rows"]
    export_months = [selected_month] if selected_month else list(range(1, 13))
    if quantities_only or hide_empty_rows:
        rows = [r for r in rows if any(
            (r.get("months", {}).get(str(m), {}).get("quantity", 0) or 0) > 0
            for m in export_months
        )]
    country_name = matrix.get("countryName", country_code)
    return generate_order_genius_excel(
        rows, country_code, country_name, year,
        include_historical_with_quantity,
        selected_months=export_months,
    )


def export_pi_matrix(
    session: Session,
    country_code: str,
    year: int,
    brand: str | None = None,
    model_name: str | None = None,
    powertrain: str | None = None,
    version: str | None = None,
    colour: str | None = None,
    material_code_search: str | None = None,
    selected_month: int | None = None,
    hide_empty_rows: bool = False,
    freight_eur: float | None = None,
    insurance_eur: float | None = None,
    domestic_freight_eur: float | None = None,
    domestic_insurance_eur: float | None = None,
    selection_date: date | None = None,
    allowed_brands: set[str] | None = None,
) -> io.BytesIO:
    """Generate a PI workbook using the current Order Genius selection."""
    matrix = build_matrix(session, country_code, year,
                          brand=brand, model_name=model_name,
                          powertrain=powertrain, version=version, colour=colour,
                          material_code_search=material_code_search,
                          selection_date=selection_date, allowed_brands=allowed_brands)
    if matrix.get("fobConflicts"):
        conflicts = ", ".join(
            f"{item['materialCode']}/{item['countryCode']}"
            for item in matrix["fobConflicts"][:5]
        )
        raise ValueError(
            f"PI export blocked: confirm BOM Admin Single FOB for {conflicts}"
        )
    rows = matrix["rows"]
    export_months = [selected_month] if selected_month else list(range(1, 13))
    if hide_empty_rows:
        rows = [r for r in rows if any(
            (r.get("months", {}).get(str(m), {}).get("quantity", 0) or 0) > 0
            for m in export_months
        )]

    nl_fobs = repo.list_fob_by_country(session, "NL")
    nl_fob_by_material_code = {
        fob.material_code: float(fob.final_fob_eur) if fob.final_fob_eur is not None else None
        for fob in nl_fobs
    }
    country_name = matrix.get("countryName", country_code)
    return generate_order_genius_pi_excel(
        rows=rows,
        country_code=country_code,
        country_name=country_name,
        year=year,
        quantity_month=selected_month,
        nl_fob_by_material_code=nl_fob_by_material_code,
        freight_eur=freight_eur,
        insurance_eur=insurance_eur,
        domestic_freight_eur=domestic_freight_eur,
        domestic_insurance_eur=domestic_insurance_eur,
    )


# ── Order Quantity Import (round-trip: export → edit → re-import) ─────


def preview_order_quantity_import(
    session: Session,
    parsed: OrderQuantityImport,
) -> dict:
    """Match parsed rows against the database and return a preview diff.

    Returns a dict with:
      - countryCode, year
      - matchedRows: rows with existing quantity cells found
      - newRows: material codes not found in the system
      - fobChanges: rows where Excel FOB differs from current system FOB
      - totalCells: total quantity cells in the import
      - errorCells: cells with parse errors
      - errors: file-level errors
    """
    result: dict = {
        "countryCode": parsed.country_code,
        "year": parsed.year,
        "matchedRows": [],
        "newRows": [],
        "fobChanges": [],
        "totalCells": 0,
        "errorCells": 0,
        "errors": parsed.errors.copy(),
    }

    if parsed.errors:
        return result

    for row in parsed.rows:
        # Check if material code exists
        existing_sku = repo.get_sku_by_material_code(session, row.material_code)
        if not existing_sku:
            result["newRows"].append({
                "materialCode": row.material_code,
                "modelName": row.model_name,
                "version": row.version,
                "colour": row.colour,
                "reason": "Material code not found in system",
            })
            continue

        # Check FOB divergence
        fob_record = repo.get_fob_for_country_sku(session, parsed.country_code, row.material_code)
        current_fob = float(fob_record.final_fob_eur) if fob_record else None

        fob_changed = False
        if row.fob_eur is not None and current_fob is not None:
            if abs(row.fob_eur - current_fob) > 0.01:
                fob_changed = True
                result["fobChanges"].append({
                    "materialCode": row.material_code,
                    "excelFob": row.fob_eur,
                    "systemFob": current_fob,
                })

        matched_cells = []
        periods = repo.list_country_template_fob_periods(session, parsed.country_code, existing_sku.bom_template)
        colour_pricing = repo.resolve_colour_surcharge_for_sku(
            session, existing_sku, repo.resolve_effective_colour_tier(existing_sku),
        )
        for cell in row.cells:
            result["totalCells"] += 1
            if cell.error:
                result["errorCells"] += 1

            # Find existing quantity cell
            existing_qty = repo.get_quantity_cell(
                session, parsed.country_code, parsed.year, cell.month, row.material_code,
            )
            old_qty = existing_qty.quantity if existing_qty else None
            old_row_version = existing_qty.row_version if existing_qty else 0
            if cell.quantity == (old_qty or 0) and not cell.error:
                continue

            availability = resolve_month_effective_fob(
                session, parsed.country_code, existing_sku, parsed.year, cell.month,
                default_fob=fob_record, periods=periods, uses_periods=bool(periods),
                colour_pricing=colour_pricing,
            )
            error = cell.error or (availability["reason"] if not availability["isEditable"] else None)
            if error and not cell.error:
                result["errorCells"] += 1
            if cell.quantity != (old_qty or 0) or error:
                matched_cells.append({
                    "month": cell.month,
                    "oldQuantity": old_qty,
                    "newQuantity": cell.quantity,
                    "error": error,
                    "rowVersion": old_row_version,
                })

        if matched_cells:
            result["matchedRows"].append({
                "materialCode": row.material_code,
                "modelName": row.model_name or (existing_sku.model_name if existing_sku else ""),
                "version": row.version or (existing_sku.version if existing_sku else ""),
                "colour": row.colour or (existing_sku.exterior_color_name if existing_sku else ""),
                "excelFob": row.fob_eur,
                "systemFob": current_fob,
                "fobChanged": fob_changed,
                "lifecycleStatus": existing_sku.lifecycle_status if existing_sku else "unknown",
                "cells": matched_cells,
                "rowErrors": row.errors,
            })

    return result


def apply_order_quantity_import(
    session: Session,
    parsed: OrderQuantityImport,
    username: str,
) -> dict:
    """Apply confirmed quantity changes from an imported Excel.

    Returns {"appliedCells": int, "skippedCells": int, "errors": [...]}
    """
    applied = 0
    skipped = 0
    errors: list[str] = []

    for row in parsed.rows:
        existing_sku = repo.get_sku_by_material_code(session, row.material_code)
        if not existing_sku:
            skipped += len(row.cells)
            errors.append(f"{row.material_code}: material code not found in active SKU master")
            continue

        for cell in row.cells:
            if cell.error:
                skipped += 1
                continue

            existing = repo.get_quantity_cell(
                session, parsed.country_code, parsed.year, cell.month, row.material_code,
            )
            expected_version = existing.row_version if existing else 0
            if cell.quantity == (existing.quantity if existing else 0):
                skipped += 1
                continue

            try:
                update_quantity_cell(
                    session, country_code=parsed.country_code, order_year=parsed.year,
                    order_month=cell.month, material_code=row.material_code,
                    quantity=cell.quantity, updated_by=username, expected_version=expected_version,
                )
                applied += 1
            except ValueError as exc:
                errors.append(f"{row.material_code} M{cell.month}: {exc}")
                skipped += 1

    return {"appliedCells": applied, "skippedCells": skipped, "errors": errors}
