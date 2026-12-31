"""API routes for Order Genius — Material Master upload, FOB matrix, export."""

from __future__ import annotations

import io
import math
from calendar import monthrange
from datetime import date
from uuid import UUID
import uuid as uuid_module
from pathlib import Path

from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, Request, UploadFile
from fastapi.responses import StreamingResponse
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.api.order_genius_schemas import (
    BomTemplateFobAdjustment,
    BomTemplatePhaseAdjustment,
    ColourSurchargeUpdate,
    ExportRequest,
    PublishBaselineRequest,
    QuantityCellUpdate,
    RemarkUpdate,
    SpecialColourSurchargeUpdate,
)
from app.core.config import PROJECT_ROOT
from app.core.security import (require_min_role, require_roles, validate_country_access,
                               validate_brand_access, ordering_brands, ordering_countries, is_admin)
from app.db.models import CountryPaymentTermMaster, CountryTemplateFobPeriod, PaymentTermAuditLog, PaymentTermPriceRule, User
from app.db.session import get_db_session
from app.infra import order_genius_repository as repo
from app.services import country_material_finance_import_service as finance_import
from app.services import material_master_upload_service as upload_svc
from app.services.backup_utils import backup_ordering_schema
from app.services.bom_admin_export_service import build_bom_admin_workbook
from app.services.order_genius_service import (
    prepare_bom_export_rows,
    apply_order_quantity_import,
    build_matrix,
    build_matrix_batch,
    build_material_timeline,
    build_options,
    export_matrix,
    get_fob_for_sku,
    preview_order_quantity_import,
    update_quantity_cell,
    update_remark,
)
from app.services.ordering_normalization import clean_text, normalize_brand, normalize_brand_text
from app.services.powertrain_normalizer import normalize_powertrain
from app.services.coc_fill_service import read_wvta_reference, set_wvta_reference
from app.services.material_replacement_service import (replacement_catalog, save_replacement,
    material_notices, acknowledge_material_notice)
from app.services.order_quantity_parser import parse_order_quantity_xlsx

router = APIRouter(prefix="/order-genius", tags=["order_genius"])


def _validate_material_access(session: Session, user, material_codes: list[str]) -> None:
    if is_admin(user.role):
        return
    skus = repo.get_skus_by_material_codes_any_status(session, material_codes)
    for code in material_codes:
        sku = skus.get(str(code).strip().upper())
        validate_brand_access(session, user, sku.brand if sku else None)


def _validate_template_access(session: Session, user, template: str, baseline_id=None) -> None:
    if is_admin(user.role):
        return
    baseline = repo.get_latest_baseline(session) if baseline_id is None else None
    baseline_id = baseline_id or (baseline.baseline_version_id if baseline else None)
    skus = repo.list_bom_template_skus(session, template, baseline_id) if baseline_id else []
    if not skus:
        raise HTTPException(404, "BOM template not found")
    for sku in skus:
        validate_brand_access(session, user, sku.brand)


def _validate_material_template_access(session: Session, user, material_code: str) -> None:
    if is_admin(user.role):
        return
    sku = repo.get_sku_by_material_code_any_status(session, material_code)
    if not sku:
        raise HTTPException(404, "Material not found")
    _validate_template_access(session, user, sku.bom_template, sku.baseline_version_id)


def _body_bool(value: object) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "on"}
    return bool(value)


def _selected_month_from_body(body: dict) -> int | None:
    selected_month_raw = body.get("selectedMonth", body.get("selected_month"))
    if selected_month_raw in (None, ""):
        return None
    try:
        selected_month = int(selected_month_raw)
    except (TypeError, ValueError) as exc:
        raise HTTPException(status_code=400, detail="selectedMonth must be 1-12") from exc
    if selected_month < 1 or selected_month > 12:
        raise HTTPException(status_code=400, detail="selectedMonth must be 1-12")
    return selected_month


def _optional_float_from_body(body: dict, key: str) -> float | None:
    value = body.get(key)
    if value in (None, ""):
        return None
    try:
        number = float(value)
        if not math.isfinite(number):
            raise ValueError
        return number
    except (TypeError, ValueError) as exc:
        raise HTTPException(status_code=400, detail=f"{key} must be numeric") from exc


def _parse_fob_value(raw_value: object) -> float | None:
    if raw_value in (None, "", 0, "0"):
        return None
    try:
        return float(raw_value)
    except (TypeError, ValueError) as exc:
        raise HTTPException(status_code=400, detail="finalFobEur must be numeric") from exc


def _parse_iso_date(raw_value: object, field_name: str, *, required: bool = False) -> date | None:
    value = clean_text(raw_value)
    if not value:
        if required:
            raise HTTPException(status_code=400, detail=f"{field_name} is required")
        return None
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"{field_name} must be YYYY-MM-DD") from exc


def _parse_lifecycle_date(
    raw_value: object,
    field_name: str,
    *,
    end_of_month: bool = False,
) -> date | None:
    """Accept exact dates and migrate legacy YYYY-MM boundaries explicitly."""
    value = clean_text(raw_value)
    if not value:
        return None
    if len(value) == 7:
        try:
            year, month = (int(part) for part in value.split("-", 1))
            day = monthrange(year, month)[1] if end_of_month else 1
            return date(year, month, day)
        except (TypeError, ValueError) as exc:
            raise HTTPException(
                status_code=400,
                detail=f"{field_name} must be YYYY-MM-DD",
            ) from exc
    return _parse_iso_date(value, field_name)


def _country_template_fob_period_payload(row: CountryTemplateFobPeriod) -> dict:
    return repo.country_template_fob_period_payload(row)


def _export_filter_params(body: dict) -> dict:
    return {
        "brand": body.get("brand"),
        "model_name": body.get("model"),
        "powertrain": body.get("powertrain"),
        "version": body.get("version"),
        "colour": body.get("colour"),
        "material_code_search": body.get("materialCodeSearch") or body.get("material_code_search"),
        "selected_month": _selected_month_from_body(body),
        "selection_date": _parse_iso_date(
            body.get("selectionDate") or body.get("selection_date"),
            "selectionDate",
        ),
        "hide_empty_rows": _body_bool(body.get("hideEmptyRows", body.get("hide_empty_rows", False))),
    }


def _export_filename_suffix(filters: dict) -> str:
    is_filtered = any([
        filters.get("brand"),
        filters.get("model_name"),
        filters.get("powertrain"),
        filters.get("version"),
        filters.get("colour"),
        filters.get("material_code_search"),
        filters.get("selected_month"),
        filters.get("selection_date"),
        filters.get("hide_empty_rows"),
    ])
    suffix = "_filtered" if is_filtered else ""
    if filters.get("selected_month"):
        suffix += f"_M{filters['selected_month']:02d}"
    if filters.get("selection_date"):
        suffix += f"_{filters['selection_date'].isoformat()}"
    return suffix


# ── Upload helpers (filesystem-based, mirroring engineering_config) ───


UPLOAD_SESSION_DIR = PROJECT_ROOT / "04_Processed_data" / "ops" / "order_genius_uploads"


# ── Material Master Upload ────────────────────────────────────────────


@router.post("/material-master-uploads/initiate")
def initiate_material_master_upload(
    file_name: str = Query(),
    total_size: int = Query(ge=1),
    chunk_size: int = Query(default=5 * 1024 * 1024, ge=1024, le=50 * 1024 * 1024),
    _=Depends(require_min_role("editor")),
) -> dict:
    meta = upload_svc.initiate_upload(file_name, total_size, chunk_size)
    return meta


@router.get("/material-master-uploads/{upload_id}")
def get_material_master_upload_session(
    upload_id: str,
    user=Depends(require_min_role("editor")),
) -> dict:
    try:
        meta = upload_svc.get_session(upload_id)
        if not is_admin(user.role):
            meta.pop("preview", None)  # Older sessions may contain an unrestricted comparison.
        return meta
    except FileNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e)) from e


@router.put("/material-master-uploads/{upload_id}/parts/{part_number}")
async def upload_material_master_chunk(
    upload_id: str,
    part_number: int,
    request: Request,
    _=Depends(require_min_role("editor")),
) -> dict:
    chunk_data = await request.body()
    try:
        return upload_svc.upload_chunk(upload_id, part_number, chunk_data)
    except FileNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e)) from e
    except ValueError as e:
        raise HTTPException(status_code=409, detail=str(e)) from e


@router.post("/material-master-uploads/{upload_id}/complete")
def complete_material_master_upload(
    upload_id: str,
    _=Depends(require_min_role("editor")),
) -> dict:
    try:
        return upload_svc.complete_upload(upload_id)
    except FileNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e)) from e
    except ValueError as e:
        raise HTTPException(status_code=409, detail=str(e)) from e


@router.post("/material-master-uploads/{upload_id}/parse")
def parse_material_master_upload(
    upload_id: str,
    _=Depends(require_min_role("editor")),
) -> dict:
    try:
        return upload_svc.parse_upload(upload_id)
    except FileNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e)) from e
    except ValueError as e:
        raise HTTPException(status_code=409, detail=str(e)) from e


@router.get("/material-master-uploads/{upload_id}/preview")
def preview_material_master_upload(
    upload_id: str,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    brands = ordering_brands(session, user)
    if brands == set():
        raise HTTPException(403, "No brands assigned. Contact your administrator.")
    try:
        return upload_svc.preview_upload(session, upload_id, allowed_brands=brands)
    except FileNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=409, detail=str(e))


@router.post("/material-master-uploads/{upload_id}/publish")
def publish_material_master(
    upload_id: str,
    body: dict | None = None,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("admin")),
) -> dict:
    try:
        backup_ordering_schema("publish_baseline")
        notes = body.get("notes") if body else None
        result = upload_svc.publish_upload(
            session, upload_id, user.name, notes
        )
        session.commit()
        return result
    except FileNotFoundError as e:
        session.rollback()
        raise HTTPException(status_code=404, detail=str(e))
    except repo.CountryFobConflict as e:
        session.rollback()
        raise HTTPException(status_code=409, detail=str(e)) from e
    except ValueError as e:
        session.rollback()
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        session.rollback()
        raise HTTPException(status_code=500, detail=str(e))


# ── Payment Terms & Colour Surcharges ─────────────────────────────────


@router.get("/payment-terms")
def list_payment_terms(
    session: Session = Depends(get_db_session),
    _=Depends(require_roles("order_filler", "editor", "admin")),
) -> dict:
    rules = repo.list_payment_term_rules(session)
    return {
        "items": [
            {
                "paymentTermRuleId": str(r.payment_term_rule_id),
                "paymentTermCode": r.payment_term_code,
                "paymentMethod": r.payment_method,
                "lcDays": r.lc_days,
                "fobAdjustmentEur": float(r.fob_adjustment_eur),
                "adjustmentRate": (
                    float(r.adjustment_rate) if r.adjustment_rate else None
                ),
                "isActive": r.is_active,
            }
            for r in rules
        ],
    }


@router.get("/colour-surcharges")
def list_colour_surcharges(
    session: Session = Depends(get_db_session),
    user=Depends(require_roles("order_filler", "editor", "admin")),
) -> dict:
    rules = repo.list_colour_surcharges(session)
    allowed = ordering_brands(session, user)
    rules = [rule for rule in rules if allowed is None or str(rule.brand or "").upper() in allowed]
    return {
        "items": [
            {
                "colourSurchargeRuleId": str(r.colour_surcharge_rule_id),
                "brand": r.brand,
                "colourType": r.colour_type,
                "surchargeEur": float(r.surcharge_eur),
                "isActive": r.is_active,
            }
            for r in rules
        ],
    }


@router.patch("/colour-surcharges")
def update_colour_surcharge(
    body: ColourSurchargeUpdate,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("admin")),
) -> dict:
    validate_brand_access(session, user, body.brand)
    try:
        rule = repo.upsert_colour_surcharge(
            session,
            body.brand,
            body.colourType,
            body.surchargeEur,
        )
        reprice = repo.reprice_brand_colour_surcharge_fobs(
            session,
            body.brand,
            body.colourType,
            changed_by=user.name,
            allowed_countries=ordering_countries(session, user),
            allowed_brands=ordering_brands(session, user),
        )
        session.commit()
        session.refresh(rule)
    except ValueError as exc:
        session.rollback()
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except IntegrityError as exc:
        session.rollback()
        raise HTTPException(
            status_code=409,
            detail="Colour surcharge rule already exists",
        ) from exc
    return {
        "colourSurchargeRuleId": str(rule.colour_surcharge_rule_id),
        "brand": rule.brand,
        "colourType": rule.colour_type,
        "surchargeEur": float(rule.surcharge_eur),
        "isActive": rule.is_active,
        "reprice": reprice,
    }


@router.get("/special-colour-surcharges")
def list_special_colour_surcharges(
    session: Session = Depends(get_db_session),
    user=Depends(require_roles("order_filler", "editor", "admin")),
) -> dict:
    rules = repo.list_special_colour_surcharges(session)
    allowed = ordering_brands(session, user)
    rules = [rule for rule in rules if allowed is None or str(rule.brand or "").upper() in allowed]
    return {
        "items": [
            {
                "specialColourSurchargeRuleId": str(r.special_colour_surcharge_rule_id),
                "brand": r.brand,
                "modelName": r.model_name,
                "colourCode": r.colour_code,
                "colourTier": r.colour_tier,
                "colourName": r.colour_name,
                "surchargeEur": float(r.surcharge_eur),
                "isActive": r.is_active,
            }
            for r in rules
        ],
    }


@router.patch("/special-colour-surcharges")
def update_special_colour_surcharge(
    body: SpecialColourSurchargeUpdate,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("admin")),
) -> dict:
    validate_brand_access(session, user, body.brand)
    try:
        rule = repo.upsert_special_colour_surcharge(
            session,
            body.brand,
            body.colourCode,
            body.surchargeEur,
            model_name=body.modelName,
            colour_name=body.colourName,
            colour_tier=body.colourTier,
        )
        session.flush()
        reprice = repo.reprice_special_colour_surcharge_fobs(
            session,
            rule.brand,
            rule.colour_code,
            model_name=rule.model_name,
            colour_tier=rule.colour_tier,
            changed_by=user.name,
            allowed_countries=ordering_countries(session, user),
            allowed_brands=ordering_brands(session, user),
        )
        session.commit()
        session.refresh(rule)
    except ValueError as exc:
        session.rollback()
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except IntegrityError as exc:
        session.rollback()
        raise HTTPException(
            status_code=409,
            detail="Special colour surcharge rule already exists",
        ) from exc
    return {
        "specialColourSurchargeRuleId": str(rule.special_colour_surcharge_rule_id),
        "brand": rule.brand,
        "modelName": rule.model_name,
        "colourCode": rule.colour_code,
        "colourTier": rule.colour_tier,
        "colourName": rule.colour_name,
        "surchargeEur": float(rule.surcharge_eur),
        "isActive": rule.is_active,
        "reprice": reprice,
    }


@router.get("/colour-surcharge-reprice/audit")
def audit_colour_surcharge_reprice(
    material_codes: str | None = Query(default=None, alias="materialCodes"),
    country_code: str | None = Query(default=None, alias="countryCode"),
    user=Depends(require_roles("order_filler", "editor", "admin")),
    session: Session = Depends(get_db_session),
) -> dict:
    codes = (
        [clean_text(code) for code in material_codes.split(",") if clean_text(code)]
        if material_codes
        else None
    )
    return repo.audit_colour_surcharge_reprice(
        session,
        allowed_brands=ordering_brands(session, user),
        allowed_countries=ordering_countries(session, user),
        material_codes=codes,
        country_code=country_code,
    )


@router.post("/colour-surcharge-reprice/apply")
def apply_colour_surcharge_reprice(
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("admin")),
) -> dict:
    preview_fingerprint = clean_text(body.get("previewFingerprint"))
    if not preview_fingerprint:
        raise HTTPException(status_code=400, detail="previewFingerprint is required")
    material_codes = body.get("materialCodes")
    if material_codes is not None and not isinstance(material_codes, list):
        raise HTTPException(status_code=400, detail="materialCodes must be a list")
    codes = (
        [clean_text(code) for code in material_codes if clean_text(code)]
        if material_codes is not None
        else None
    )
    _validate_material_access(session, user, codes or [])
    if body.get("countryCode"):
        validate_country_access(session, user.name, user.role, str(body["countryCode"]))
    try:
        result = repo.apply_colour_surcharge_reprice_audit(
            session,
            preview_fingerprint,
            allowed_brands=ordering_brands(session, user),
            allowed_countries=ordering_countries(session, user),
            material_codes=codes,
            country_code=body.get("countryCode"),
            changed_by=user.name,
        )
        session.commit()
        return result
    except ValueError as exc:
        session.rollback()
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.get("/colour-hex-rules")
def list_colour_hex_rules(
    session: Session = Depends(get_db_session),
    user=Depends(require_roles("order_filler", "editor", "admin")),
) -> dict:
    """Return derived colour swatch rules and conflicts from material SKUs."""
    brands = ordering_brands(session, user)
    items = repo.list_colour_hex_rules(session, allowed_brands=brands)
    summary = repo.summarize_colour_hex_rules(items)
    if is_admin(user.role):
        summary.update(repo.summarize_invalid_colour_rule_identities(session))
    return {"items": items, "summary": summary}


@router.get("/colour-hex-rules/preview")
def preview_colour_rule_fills(
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    """Preview new shared brand+code standards and SKU synchronization."""
    return repo.preview_colour_rule_fills(session, allowed_brands=ordering_brands(session, user))


@router.post("/colour-hex-rules/apply")
def apply_colour_rule_fills(
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    material_codes = body.get("materialCodes")
    preview_fingerprint = clean_text(body.get("previewFingerprint"))
    if not isinstance(material_codes, list):
        raise HTTPException(status_code=400, detail="materialCodes must be a list")
    if not preview_fingerprint:
        raise HTTPException(status_code=400, detail="previewFingerprint is required")
    _validate_material_access(session, user, material_codes)
    try:
        result = repo.apply_colour_rule_fills(
            session,
            material_codes,
            preview_fingerprint,
            allowed_brands=ordering_brands(session, user),
        )
    except ValueError as exc:
        session.rollback()
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    session.commit()
    return result


@router.get("/colour-hex-rules/lookup")
def lookup_colour_rule(
    brand: str = Query(...),
    colour_code: str | None = Query(None, alias="colourCode"),
    colour_name: str | None = Query(None, alias="colourName"),
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    validate_brand_access(session, user, brand)
    try:
        return repo.lookup_colour_rule(
            session,
            brand,
            colour_code or "",
            colour_name=colour_name,
            allowed_brands=ordering_brands(session, user),
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.patch("/colour-hex-rules/standard")
def set_colour_hex_rule_standard(
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    """Save the shared colour and optionally confirm this material atomically."""
    validate_brand_access(session, user, body.get("brand"))
    _validate_material_access(session, user, [sku.material_code for sku in repo._list_colour_rule_candidate_skus(
        session, str(body.get("brand") or ""), str(body.get("colourCode", body.get("colour_code")) or ""),
    )])
    if body.get("confirmMaterialCode"):
        _validate_material_access(session, user, [str(body["confirmMaterialCode"])])
    try:
        confirm_code = clean_text(body.get("confirmMaterialCode")).upper()
        confirm_sku = repo.get_sku_by_material_code_any_status(session, confirm_code) if confirm_code else None
        if confirm_code and (confirm_sku is None or (
            repo.resolve_material_brand(confirm_sku.brand, confirm_sku.model_name, confirm_sku.bom_template),
            clean_text(confirm_sku.exterior_color_code).upper(),
        ) != (repo.normalize_brand(body.get("brand")), clean_text(body.get("colourCode")).upper())):
            raise ValueError("Confirmation material must belong to this brand + code / 确认物料必须属于当前品牌及色码")
        result = repo.set_standard_colour_hex_for_rule(
            session,
            brand=str(body.get("brand") or ""),
            colour_code=str(body.get("colourCode", body.get("colour_code")) or ""),
            colour_name=str(body.get("colourName", body.get("colour_name")) or ""),
            colour_hex=body.get("colourHex", body.get("colour_hex")),
        )
        if confirm_sku is not None:
            confirm_sku.colour_code_confirmed = True
    except ValueError as exc:
        session.rollback()
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    session.commit()
    return result


@router.get("/countries")
def list_countries_with_payment_terms(
    session: Session = Depends(get_db_session),
    user=Depends(require_roles("order_filler", "editor", "admin")),
) -> dict:
    countries = repo.list_ordering_country_options(session)

    allowed = ordering_countries(session, user)
    if allowed is not None:
        countries = [country for country in countries if country["countryCode"] in allowed]

    return {
        "items": [
            {
                "countryCode": c["countryCode"],
                "countryName": c["countryName"],
                "paymentTermCode": c["paymentTermCode"],
                "paymentMethod": c["paymentMethod"],
                "lcDays": c["lcDays"],
            }
            for c in countries
        ],
    }


@router.get("/account-country-options")
def list_account_country_options(
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("viewer")),
) -> dict:
    """Keep the country directory available without exposing commercial terms."""
    countries = repo.list_ordering_country_options(session)
    if not is_admin(user.role):
        countries = [
            {**country, "paymentTermCode": None, "paymentMethod": None, "lcDays": None}
            for country in countries
        ]
    return {"items": countries}


@router.get("/fob-countries")
def list_order_genius_fob_countries(
    session: Session = Depends(get_db_session),
    user=Depends(require_roles("order_filler", "editor", "admin")),
) -> dict:
    """Return countries that currently have active material FOB rows."""
    allowed = ordering_countries(session, user)
    return {"countries": [code for code in repo.list_active_fob_country_codes(session)
                          if allowed is None or code in allowed]}


# ── Order Genius Matrix ───────────────────────────────────────────────


@router.get("/options")
def get_order_genius_options(
    country: str = Query(),
    brand: str | None = Query(default=None),
    model: str | None = Query(default=None),
    powertrain: str | None = Query(default=None),
    version: str | None = Query(default=None),
    colour: str | None = Query(default=None),
    session: Session = Depends(get_db_session),
    user=Depends(require_roles("order_filler", "editor", "admin")),
) -> dict:
    validate_country_access(session, user.name, user.role, country)
    return build_options(
        session,
        allowed_brands=ordering_brands(session, user),
        country_code=country,
        brand=brand,
        model_name=model,
        powertrain=powertrain,
        version=version,
        colour=colour,
    )


@router.get("/matrix")
def get_order_genius_matrix(
    country: str = Query(),
    year: int = Query(),
    brand: str | None = Query(default=None),
    model: str | None = Query(default=None),
    powertrain: str | None = Query(default=None),
    version: str | None = Query(default=None),
    colour: str | None = Query(default=None),
    material_code_search: str | None = Query(default=None),
    selection_date: str | None = Query(default=None),
    include_historical: bool = Query(default=False),
    session: Session = Depends(get_db_session),
    user=Depends(require_roles("order_filler", "editor", "admin")),
) -> dict:
    validate_country_access(session, user.name, user.role, country)
    return build_matrix(
        session,
        allowed_brands=ordering_brands(session, user),
        country_code=country,
        year=year,
        brand=brand,
        model_name=model,
        powertrain=powertrain,
        version=version,
        colour=colour,
        material_code_search=material_code_search,
        selection_date=_parse_iso_date(selection_date, "selectionDate"),
        include_historical=include_historical,
    )


@router.post("/matrix/batch")
def get_order_genius_matrix_batch(
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_roles("order_filler", "editor", "admin")),
) -> dict:
    countries_raw = body.get("countries")
    if not isinstance(countries_raw, list):
        raise HTTPException(status_code=400, detail="countries must be a list")

    countries: list[str] = []
    seen: set[str] = set()
    for value in countries_raw:
        country = str(value or "").strip().upper()
        if country and country not in seen:
            countries.append(country)
            seen.add(country)
    if not countries:
        raise HTTPException(status_code=400, detail="countries is required")
    if len(countries) > 80:
        raise HTTPException(status_code=400, detail="too many countries")

    try:
        year = int(body.get("year"))
    except (TypeError, ValueError) as exc:
        raise HTTPException(status_code=400, detail="year is required") from exc

    filters = {
        "brand": body.get("brand") or None,
        "model_name": body.get("model") or body.get("modelName") or None,
        "powertrain": body.get("powertrain") or None,
        "version": body.get("version") or None,
        "colour": body.get("colour") or None,
        "material_code_search": (
            body.get("materialCodeSearch")
            or body.get("material_code_search")
            or None
        ),
        "selection_date": _parse_iso_date(
            body.get("selectionDate") or body.get("selection_date"),
            "selectionDate",
        ),
        "include_historical": bool(body.get("includeHistorical", False)),
    }

    errors: dict[str, str] = {}
    valid_countries: list[str] = []
    for country in countries:
        try:
            validate_country_access(session, user.name, user.role, country)
            valid_countries.append(country)
        except HTTPException as exc:
            errors[country] = str(exc.detail)

    matrices = build_matrix_batch(
        session,
        allowed_brands=ordering_brands(session, user),
        country_codes=valid_countries,
        year=year,
        **filters,
    )
    return {"matrices": matrices, "errors": errors}


@router.patch("/quantity-cell")
def patch_quantity_cell(
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_roles("editor", "admin", "order_filler")),
) -> dict:
    _validate_material_access(session, user, [str(body.get("materialCode", body.get("material_code", "")))])
    try:
        country_code = body.get("countryCode", body.get("country_code", ""))
        validate_country_access(session, user.name, user.role, country_code)
        result = update_quantity_cell(
            session,
            country_code=country_code,
            order_year=body.get("orderYear", body.get("order_year", 0)),
            order_month=body.get("orderMonth", body.get("order_month", 0)),
            material_code=body.get("materialCode", body.get("material_code", "")),
            quantity=body.get("quantity", 0),
            updated_by=user.name,
            expected_version=body.get("rowVersion", body.get("row_version", 1)),
            include_historical=bool(body.get("includeHistorical", False)),
            expected_allocated_quantity=body.get("expectedAllocatedQuantity"),
        )
        session.commit()
        return result
    except HTTPException:
        session.rollback()
        raise
    except repo.CountryFobConflict as e:
        session.rollback()
        raise HTTPException(status_code=409, detail=str(e)) from e
    except ValueError as e:
        session.rollback()
        msg = str(e)
        if "Historical" in msg:
            raise HTTPException(status_code=400, detail=msg)
        if "Concurrent" in msg:
            raise HTTPException(status_code=409, detail=msg)
        raise HTTPException(status_code=400, detail={"code": "material_unavailable", "country": body.get("countryCode", ""),
            "materialCode": body.get("materialCode", ""), "month": f"{body.get('orderYear', 0)}-{body.get('orderMonth', 0):02d}",
            "message": msg, "suggestion": "Review this country's price periods, released colours and BOM dates before retrying. / 请定位核对该国家价格阶段、释放颜色及BOM日期后再保存，输入已保留。"})


@router.patch("/material-skus/{material_code}/colour-hex")
def patch_sku_colour_hex(
    material_code: str,
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    """Update the custom colour hex for a material SKU."""
    _validate_material_access(session, user, [material_code])
    sku = repo.get_sku_by_material_code_any_status(session, material_code)
    if not sku:
        raise HTTPException(status_code=404, detail="Material code not found")
    try:
        colour_hex = repo.normalize_colour_hex_value(body.get("colourHex"))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    sku.colour_hex = colour_hex
    if colour_hex and repo.uses_shared_colour_standard(sku) and not repo.is_placeholder_colour_name(
        sku.exterior_color_name,
        sku.exterior_color_code,
    ):
        brand = repo.resolve_material_brand(
            sku.brand,
            getattr(sku, "model_name", None),
            getattr(sku, "bom_template", None),
        )
        repo.upsert_colour_standard_from_sku(
            session,
            brand,
            sku.exterior_color_code,
            sku.exterior_color_name,
            colour_hex,
        )
    session.commit()
    return {"materialCode": sku.material_code, "colourHex": sku.colour_hex}


@router.patch("/material-skus/{material_code}/confirm-colour-code")
def confirm_colour_code(
    material_code: str,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    """Mark a material SKU's colour code as confirmed (not auto-generated)."""
    _validate_material_access(session, user, [material_code])
    sku = repo.get_sku_by_material_code_any_status(session, material_code)
    if not sku:
        raise HTTPException(status_code=404)
    sku.colour_code_confirmed = True
    session.commit()
    return {"materialCode": sku.material_code, "colourCodeConfirmed": True}


@router.patch("/material-skus/{material_code}/colour-code")
def patch_colour_code(
    material_code: str,
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    """Update colour code and regenerate material code."""
    _validate_material_access(session, user, [material_code])
    sku = repo.get_sku_by_material_code_any_status(session, material_code)
    if not sku:
        raise HTTPException(status_code=404)
    old_material_code = sku.material_code
    old_colour_code = clean_text(sku.exterior_color_code).upper()
    new_code = clean_text(body.get("colourCode")).upper()
    copy_if_referenced = body.get("copyIfReferenced") is True
    if copy_if_referenced and not is_admin(user.role):
        raise HTTPException(status_code=403, detail="Only an administrator can archive and copy a material.")
    create_version = False
    if new_code and new_code != old_colour_code and copy_if_referenced:
        create_version = repo.material_codes_referenced_by_pi(session, [old_material_code])
    elif new_code != old_colour_code:
        try:
            repo.require_unreferenced_material_codes(session, [old_material_code])
        except ValueError as exc:
            session.rollback()
            raise HTTPException(status_code=409, detail=str(exc)) from exc
    if not new_code:
        sku.exterior_color_code = ""
        sku.colour_code_confirmed = False
        session.commit()
        return {
            "materialCode": sku.material_code,
            "colourCode": "",
            "colourCodeConfirmed": False,
        }

    code_changed = new_code != old_colour_code
    colour_name_supplied = "colourName" in body or "colour_name" in body
    colour_hex_supplied = "colourHex" in body or "colour_hex" in body
    requested_name = (
        body.get("colourName", body.get("colour_name"))
        if colour_name_supplied
        else (None if code_changed else sku.exterior_color_name)
    )
    requested_hex = (
        body.get("colourHex", body.get("colour_hex"))
        if colour_hex_supplied
        else sku.colour_hex
    )
    try:
        brand = repo.resolve_material_brand(sku.brand, getattr(sku, "model_name", None), getattr(sku, "bom_template", None))
        if not colour_name_supplied and code_changed:
            rule = repo.lookup_colour_rule(session, brand, new_code)
            if rule["source"] in {"persistent_rule", "brand_code_rule"} and not rule["hasNameConflict"] and not rule["hasSwatchConflict"]:
                requested_name = rule["colourName"]
        resolved_hex = repo.normalize_colour_hex_value(requested_hex) if colour_hex_supplied else requested_hex
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    resolved_name = clean_text(requested_name)
    if code_changed and repo.is_placeholder_colour_name(resolved_name, new_code):
        raise HTTPException(
            status_code=400,
            detail="Unknown or conflicting colour code requires a non-placeholder colourName",
        )
    target_standard = repo.list_persistent_colour_standard_map(session).get((brand, new_code))
    if code_changed and repo.uses_shared_colour_standard(sku) and not colour_hex_supplied and target_standard is not None and (
        repo.normalize_colour_rule_name(resolved_name) != repo.normalize_colour_rule_name(target_standard.colour_name)
        or (target_standard.colour_hex and target_standard.colour_hex != resolved_hex)
    ):
        raise HTTPException(status_code=409, detail="Target colour standard differs; review its name and swatch before correcting / 目标共享标准不同，请确认名称及色卡后重新预览")
    target_material_code = old_material_code
    try:
        bom_template = clean_text(sku.bom_template).upper()
        if code_changed and bom_template and "**" in bom_template:
            repo.correct_template_colour_scope(session, bom_template, old_colour_code, new_code, user.name)
        if create_version:
            sku = repo.copy_referenced_colour_sku(session, sku, new_code, user.name)
            target_material_code = sku.material_code
        sku.exterior_color_code = new_code
        sku.exterior_color_name = resolved_name or new_code
        sku.colour_hex = resolved_hex
        sku.colour_code_confirmed = True
        if create_version:
            session.flush()
        elif code_changed and bom_template and "**" in bom_template:
            mapping = repo.update_bom_template_material_codes(
                session,
                [old_material_code],
                bom_template,
            )
            target_material_code = mapping.get(old_material_code, old_material_code)
        elif code_changed and old_colour_code and old_colour_code in old_material_code:
            target_material_code = old_material_code.replace(old_colour_code, new_code, 1)
            repo.update_sku_material_code(session, old_material_code, target_material_code)
    except IntegrityError as exc:
        session.rollback()
        raise HTTPException(status_code=409, detail="Material or price already exists; refresh before correcting.") from exc
    except LookupError as exc:
        session.rollback()
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        detail = str(exc)
        session.rollback()
        status_code = 409 if "already exists" in detail.lower() or "referenced by a pi" in detail.lower() else 400
        raise HTTPException(status_code=status_code, detail=detail) from exc
    if (
        colour_hex_supplied
        and sku.colour_hex
        and repo.uses_shared_colour_standard(sku)
        and not repo.is_placeholder_colour_name(
            sku.exterior_color_name,
            sku.exterior_color_code,
        )
    ):
        repo.upsert_colour_standard_from_sku(
            session,
            repo.resolve_material_brand(
                sku.brand,
                getattr(sku, "model_name", None),
                getattr(sku, "bom_template", None),
            ),
            sku.exterior_color_code,
            sku.exterior_color_name,
            sku.colour_hex,
        )
    session.commit()
    return {
        "materialCode": target_material_code,
        "archivedMaterialCode": old_material_code if create_version else None,
        "colourCode": new_code,
        "colourName": sku.exterior_color_name,
        "colourHex": sku.colour_hex,
        "colourCodeConfirmed": True,
    }


@router.patch("/material-skus/{material_code}/material-code")
def patch_material_code(
    material_code: str,
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    """Update material code directly and regenerate if pattern contains **."""
    _validate_material_access(session, user, [material_code])
    new_mc = body.get("materialCode", "").strip()
    if not new_mc:
        raise HTTPException(status_code=400, detail="materialCode is required")
    try:
        mapping = repo.update_bom_template_material_codes(
            session,
            [material_code],
            new_mc,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        detail = str(exc)
        session.rollback()
        status_code = 409 if "already exists" in detail.lower() or "referenced by a pi" in detail.lower() else 400
        raise HTTPException(status_code=status_code, detail=detail) from exc
    session.commit()
    return {
        "oldMaterialCode": material_code,
        "materialCode": mapping[clean_text(material_code).upper()],
        "bomTemplate": clean_text(new_mc).upper(),
    }


@router.patch("/bom-templates/material-code")
def patch_bom_template_material_code(
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    _validate_material_access(session, user, body.get("materialCodes") or [])
    material_codes_raw = body.get("materialCodes")
    material_codes = (
        [code for code in (clean_text(item).upper() for item in material_codes_raw) if code]
        if isinstance(material_codes_raw, list)
        else []
    )
    bom_template = clean_text(body.get("bomTemplate") or body.get("materialCode")).upper()
    if not material_codes:
        raise HTTPException(status_code=400, detail="materialCodes is required")
    if not bom_template:
        raise HTTPException(status_code=400, detail="bomTemplate is required")
    try:
        mapping = repo.update_bom_template_material_codes(
            session,
            material_codes,
            bom_template,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        detail = str(exc)
        session.rollback()
        status_code = 409 if "already exists" in detail.lower() or "referenced by a pi" in detail.lower() else 400
        raise HTTPException(status_code=status_code, detail=detail) from exc
    session.commit()
    return {
        "bomTemplate": bom_template,
        "materialCodes": list(mapping.values()),
        "updated": len(mapping),
    }


def _validated_fob_adjustment(body: BomTemplateFobAdjustment, session: Session, user) -> tuple[str, list[str], list[str], float]:
    template = clean_text(body.bomTemplate).upper()
    codes = [clean_text(code).upper() for code in body.materialCodes]
    countries = sorted({clean_text(code).upper() for code in body.countryCodes})
    delta = round(body.deltaEur, 2)
    if not delta or any(len(code) != 2 or not code.isalpha() for code in countries):
        raise HTTPException(400, "Select valid countries and enter a non-zero FOB delta.")
    _validate_material_access(session, user, codes)
    _validate_template_access(session, user, template)
    for country in countries:
        validate_country_access(session, user.name, user.role, country)
    return template, codes, countries, delta


@router.post("/bom-templates/adjust-fob-phases")
def adjust_bom_template_phases(
    body: BomTemplatePhaseAdjustment,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("admin")),
) -> dict:
    template, codes, countries, delta = _validated_fob_adjustment(body, session, user)
    try:
        result = repo.adjust_template_phases(session, template, codes, countries, body.validFrom, delta,
                                             body.fingerprint, user.name)
        if body.fingerprint:
            session.commit()
        return result
    except (LookupError, ValueError, RuntimeError, IntegrityError) as exc:
        session.rollback()
        detail = "Price schedule changed. Preview again" if isinstance(exc, IntegrityError) else str(exc)
        raise HTTPException(409, detail=f"{detail}. No countries were changed.") from exc


@router.post("/bom-templates/adjust-fobs")
def adjust_bom_template_fobs(
    body: BomTemplateFobAdjustment,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("admin")),
) -> dict:
    """Apply the same delta to explicitly selected country defaults in one transaction."""
    template, codes, countries, delta = _validated_fob_adjustment(body, session, user)
    try:
        for country in countries:
            repo.update_bom_template_base_fob(
                session, template, codes, country, None, delta_eur=delta, changed_by=user.name,
            )
        session.commit()
    except (LookupError, ValueError, IntegrityError) as exc:
        session.rollback()
        detail = "Could not save the selected FOBs" if isinstance(exc, IntegrityError) else str(exc)
        raise HTTPException(409, detail=f"{country}: {detail}. No countries were changed.") from exc
    return {"countryCodes": countries, "deltaEur": delta}


@router.patch("/bom-templates/fob")
def patch_bom_template_fob(
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    _validate_material_access(session, user, body.get("materialCodes") or [])
    validate_country_access(session, user.name, user.role, str(body.get("countryCode") or body.get("country_code") or ""))
    material_codes = body.get("materialCodes")
    if not isinstance(material_codes, list) or not material_codes:
        raise HTTPException(status_code=400, detail="materialCodes is required")
    country_code = clean_text(body.get("countryCode") or body.get("country_code")).upper()
    if not country_code:
        raise HTTPException(status_code=400, detail="countryCode is required")
    if "baseFobEur" not in body and "allowedColourCodes" not in body:
        raise HTTPException(status_code=400, detail="baseFobEur or allowedColourCodes is required")
    base_raw = body.get("baseFobEur")
    base_fob = _parse_fob_value(base_raw)
    if base_raw not in (None, "", 0, 0.0) and base_fob is None:
        raise HTTPException(status_code=400, detail="baseFobEur must be a non-negative number")
    if base_fob is not None and base_fob < 0:
        raise HTTPException(status_code=400, detail="baseFobEur must be a non-negative number")
    if base_fob == 0:
        base_fob = None
    bom_template = clean_text(body.get("bomTemplate") or body.get("materialCode")).upper()
    _validate_template_access(session, user, bom_template)
    try:
        result = repo.update_bom_template_base_fob(
            session,
            bom_template,
            [clean_text(code).upper() for code in material_codes],
            country_code,
            base_fob,
            remark=clean_text(body.get("remark")) if "remark" in body else None,
            update_remark="remark" in body,
            changed_by=user.name,
        ) if "baseFobEur" in body else {"bomTemplate": bom_template, "countryCode": country_code,
            "baseFobEur": None, "updated": 0, "created": 0, "cleared": 0, "details": []}
        if "allowedColourCodes" in body:
            repo.save_default_colour_scope(session, country_code, bom_template, body["allowedColourCodes"], user.name)
        session.commit()
        return result
    except LookupError as exc:
        session.rollback()
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        session.rollback()
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except IntegrityError as exc:
        session.rollback()
        raise HTTPException(status_code=409, detail="Could not save BOM template base FOB") from exc


@router.get("/bom-templates/fob-periods")
def get_bom_template_fob_periods(
    bom_template: str = Query(alias="bomTemplate"),
    country_code: str = Query(alias="countryCode"),
    session: Session = Depends(get_db_session),
    user=Depends(require_roles("order_filler", "editor", "admin")),
) -> dict:
    _validate_template_access(session, user, bom_template)
    country = clean_text(country_code).upper()
    template = clean_text(bom_template).upper()
    if not country or not template:
        raise HTTPException(status_code=400, detail="countryCode and bomTemplate are required")
    validate_country_access(session, user.name, user.role, country)
    rows = repo.list_country_template_fob_periods(session, country, template)
    baseline = repo.get_latest_baseline(session)
    members = repo.list_bom_template_skus(session, template, baseline.baseline_version_id) if baseline else []
    colours = {clean_text(sku.exterior_color_code).upper(): {
        "colourCode": clean_text(sku.exterior_color_code).upper(),
        "colourName": sku.exterior_color_name or "", "colourHex": sku.colour_hex,
    } for sku in members if clean_text(sku.exterior_color_code)}
    return {"periods": [_country_template_fob_period_payload(row) for row in rows],
            "materialCodes": sorted(sku.material_code for sku in members),
            "colours": [colours[code] for code in sorted(colours)],
            "defaultAllowedColourCodes": repo.list_default_colour_scopes(session, country).get(template),
            "usesPeriods": repo.has_country_template_fob_periods(session, country, template)}


@router.get("/bom-templates/lifecycle-review")
def get_bom_template_lifecycle_review(
    warning_days: int = Query(default=60, alias="warningDays", ge=0, le=365),
    session: Session = Depends(get_db_session),
    user=Depends(require_roles("order_filler", "editor", "admin")),
) -> dict:
    """Return actionable BOM lifecycle drift without mutating any records."""
    return repo.review_bom_template_lifecycles(
        session,
        warning_days=warning_days,
        allowed_brands=ordering_brands(session, user),
        allowed_countries=ordering_countries(session, user),
    )


@router.put("/bom-templates/fob-periods")
def put_bom_template_fob_period(
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    _validate_template_access(session, user, str(body.get("bomTemplate") or ""))
    country = clean_text(body.get("countryCode")).upper()
    template = clean_text(body.get("bomTemplate")).upper()
    if not country or not template:
        raise HTTPException(status_code=400, detail="countryCode and bomTemplate are required")
    validate_country_access(session, user.name, user.role, country)
    valid_from = _parse_iso_date(body.get("validFrom"), "validFrom", required=True)
    valid_to = _parse_iso_date(body.get("validTo"), "validTo")
    try:
        base_fob = float(body.get("baseFobEur"))
    except (TypeError, ValueError) as exc:
        raise HTTPException(status_code=400, detail="baseFobEur must be a non-negative number") from exc
    period_id_raw = clean_text(body.get("periodId"))
    try:
        period_id = UUID(period_id_raw) if period_id_raw else None
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="periodId is invalid") from exc
    if period_id is not None:
        existing = session.get(CountryTemplateFobPeriod, period_id)
        if existing is None:
            raise HTTPException(status_code=404, detail="FOB period not found")
        validate_country_access(session, user.name, user.role, existing.country_code)
        if existing.country_code != country or existing.bom_template != template:
            raise HTTPException(
                status_code=400,
                detail="FOB period country and BOM template cannot be changed",
            )
    try:
        row = repo.save_country_template_fob_period(
            session,
            country_code=country,
            bom_template=template,
            valid_from=valid_from,
            valid_to=valid_to,
            base_fob_eur=base_fob,
            remark=clean_text(body.get("remark")) or None,
            changed_by=user.name,
            period_id=period_id,
            row_version=int(body.get("rowVersion")) if body.get("rowVersion") is not None else None,
            allowed_colour_codes=body.get("allowedColourCodes", existing.allowed_colour_codes if period_id else None),
        )
        session.commit()
        session.refresh(row)
        return _country_template_fob_period_payload(row)
    except LookupError as exc:
        session.rollback()
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except RuntimeError as exc:
        session.rollback()
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        session.rollback()
        detail = str(exc)
        status_code = 409 if "overlap" in detail.lower() else 400
        raise HTTPException(status_code=status_code, detail=detail) from exc


@router.delete("/bom-templates/fob-periods/{period_id}")
def delete_bom_template_fob_period(
    period_id: UUID,
    row_version: int = Query(alias="rowVersion"),
    preview_only: bool = Query(default=False, alias="previewOnly"),
    fingerprint: str | None = Query(default=None),
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    row = session.get(CountryTemplateFobPeriod, period_id)
    if row is None:
        raise HTTPException(status_code=404, detail="FOB period not found")
    validate_country_access(session, user.name, user.role, row.country_code)
    _validate_template_access(session, user, row.bom_template)
    try:
        preview = repo.preview_country_template_fob_period_deletion(session, period_id, row_version)
        if preview_only:
            return {"deleted": False, "periodId": str(period_id), **preview}
        if fingerprint != preview["fingerprint"]:
            raise RuntimeError("FOB schedule or default base changed; preview and confirm again / 期间或长期基准已变化，请重新预览确认")
        repo.delete_country_template_fob_period(session, period_id, row_version)
        session.commit()
        return {"deleted": True, "periodId": str(period_id), **preview}
    except LookupError as exc:
        session.rollback()
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except (RuntimeError, ValueError) as exc:
        session.rollback()
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.patch("/material-skus/{material_code}/colour-tier")
def patch_sku_colour_tier(
    material_code: str,
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    _validate_material_access(session, user, [material_code])
    colour_tier = clean_text(body.get("colourTier", body.get("colour_tier"))).lower()
    if not colour_tier:
        raise HTTPException(status_code=400, detail="colourTier is required")
    if colour_tier not in ("single", "dual", "special"):
        raise HTTPException(status_code=400, detail="colourTier must be single, dual, or special")
    ok = repo.update_sku_colour_tier(session, material_code, colour_tier)
    if not ok:
        raise HTTPException(status_code=404, detail="SKU not found")
    reprice = repo.reprice_sku_colour_surcharge_fobs(
        session,
        material_code,
        changed_by=user.name,
        allowed_countries=ordering_countries(session, user),
    )
    session.commit()
    return {"materialCode": material_code, "colourTier": colour_tier, "reprice": reprice}


@router.patch("/material-skus/{material_code}/interior")
def patch_sku_interior(
    material_code: str,
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    """Update interior fields for a material SKU."""
    _validate_material_access(session, user, [material_code])
    from sqlalchemy import update as sa_update
    from app.db.models import MaterialSkuMaster

    vals = {}
    if "interiorColorName" in body:
        vals["interior_color_name"] = body["interiorColorName"] or None
    if "interiorColourCode" in body:
        vals["interior_colour_code"] = body["interiorColourCode"] or None
    if "interiorPackage" in body:
        vals["interior_package"] = body["interiorPackage"] or None
    if "editionTag" in body:
        vals["edition_tag"] = body["editionTag"] or None
    if not vals:
        raise HTTPException(status_code=400, detail="No interior fields provided")

    result = session.execute(
        sa_update(MaterialSkuMaster)
        .where(MaterialSkuMaster.material_code == material_code)
        .values(**vals)
    )
    if result.rowcount == 0:
        raise HTTPException(status_code=404, detail="SKU not found")
    session.commit()
    return {"materialCode": material_code, "interiorColorName": vals.get("interior_color_name"),
            "interiorColourCode": vals.get("interior_colour_code"),
            "interiorPackage": vals.get("interior_package"),
            "editionTag": vals.get("edition_tag")}


@router.patch("/material-skus/{material_code}/remark")
def patch_sku_remark(
    material_code: str,
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    _validate_material_access(session, user, [material_code])
    try:
        result = update_remark(
            session,
            material_code=material_code,
            remark=body.get("remark", ""),
            changed_by=user.name,
            expected_version=body.get("rowVersion", body.get("row_version", 1)),
        )
        session.commit()
        return result
    except ValueError as e:
        session.rollback()
        msg = str(e)
        if "Concurrent" in msg:
            raise HTTPException(status_code=409, detail=msg)
        raise HTTPException(status_code=400, detail=msg)


@router.get("/material-skus/{material_code}/fob")
def get_sku_fob(
    material_code: str,
    country: str = Query(),
    session: Session = Depends(get_db_session),
    user=Depends(require_roles("order_filler", "editor", "admin")),
) -> dict:
    _validate_material_access(session, user, [material_code])
    validate_country_access(session, user.name, user.role, country)
    try:
        fob = get_fob_for_sku(session, country, material_code)
    except repo.CountryFobConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    if not fob:
        raise HTTPException(status_code=404, detail="FOB not resolved for this SKU")
    return fob


@router.get("/country-material-finance")
def list_country_material_finance(
    country: str = Query(),
    brand: str | None = Query(default=None),
    model: str | None = Query(default=None),
    powertrain: str | None = Query(default=None),
    version: str | None = Query(default=None),
    material_code: list[str] | None = Query(default=None),
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
    include_periods: bool = False,
) -> dict:
    """Return country finance/CBU rows over BOM SKUs."""
    validate_country_access(session, user.name, user.role, country)
    rows = repo.list_country_material_finance(
        session,
        country,
        allowed_brands=ordering_brands(session, user),
        material_codes=material_code,
        brand=brand,
        model_name=model,
        powertrain=powertrain,
        version=version,
        include_periods=include_periods,
    )
    return {"items": rows}


@router.get("/country-material-finance/options")
def get_country_material_finance_options(
    country: str = Query(),
    brand: str | None = Query(None),
    model: str | None = Query(None),
    powertrain: str | None = Query(None),
    version: str | None = Query(None),
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    # Unlike the ordering matrix, CBU also covers templates without a resolved FOB.
    validate_country_access(session, user.name, user.role, country)
    rows = repo.list_country_material_finance(session, country, allowed_brands=ordering_brands(session, user), limit=None)
    options = {"countryCode": country.upper(), "paymentTermCode": None, "colours": []}
    for key, field, selected in (
        ("brands", "brand", normalize_brand(brand)),
        ("models", "modelName", normalize_brand_text(model)),
        ("powertrains", "powertrain", normalize_powertrain(powertrain) if powertrain else None),
        ("versions", "version", clean_text(version)),
    ):
        options[key] = sorted({row[field] for row in rows if row[field]})
        if selected:
            rows = [row for row in rows if row[field] == selected]
    options["materialCodes"] = sorted(row["materialCode"] for row in rows)
    return options


@router.get("/country-material-finance/history")
def list_country_material_finance_history(
    country: str = Query(),
    material_code: str = Query(min_length=1),
    limit: int = Query(80, ge=1, le=200),
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
    period_id: UUID | None = None,
) -> dict:
    material = clean_text(material_code).upper()
    if not material:
        raise HTTPException(400, "material_code is required")
    row = get_material_sku_country_finance(material, country, session, user)
    return {"items": repo.list_country_material_finance_history(
        session, row["countryCode"], material, limit, period_id,
    )}


@router.post("/country-material-finance/import-preview")
def preview_country_material_finance_import(
    country: str = Form(),
    file: UploadFile | None = File(None),
    text: str | None = Form(None),
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    validate_country_access(session, user.name, user.role, country)
    if bool(file) == bool(clean_text(text)):
        raise HTTPException(400, "Provide either a file or text")
    if file:
        name = file.filename or ""
        suffix = Path(name).suffix.lower()
        data = file.file.read(10 * 1024 * 1024 + 1)
        if len(data) > 10 * 1024 * 1024:
            raise HTTPException(413, "CBU file exceeds 10 MiB")
        if suffix in {".xlsx", ".xlsm"}:
            try:
                preview = finance_import.parse_country_material_finance_xlsx(data, country, file_name=name)
            except Exception as exc:
                raise HTTPException(400, "Invalid CBU workbook") from exc
        elif suffix in {".csv", ".tsv", ".txt"}:
            try:
                text = data.decode("utf-8-sig")
            except UnicodeDecodeError as exc:
                raise HTTPException(400, "CBU text files must be UTF-8") from exc
            preview = finance_import.parse_country_material_finance_text(text, country, source_payload={"fileName": name})
        elif (file.content_type or "").startswith("image/"):
            preview = finance_import.parse_country_material_finance_image_local(data, country, file_name=name)
        else:
            raise HTTPException(415, "Unsupported CBU file type")
    else:
        preview = finance_import.parse_country_material_finance_text(text, country)
    codes = [row["materialCode"] for row in preview["rows"] if not row["error"]]
    if codes:
        visible = {row["materialCode"] for row in repo.list_country_material_finance(
            session, country, material_codes=codes, allowed_brands=ordering_brands(session, user),
        )}
        for row in preview["rows"]:
            if not row["error"] and row["materialCode"] not in visible:
                row.update(error="Material outside current scope", update=None)
    return preview


@router.get("/material-skus/{material_code}/country-finance")
def get_material_sku_country_finance(
    material_code: str,
    country: str = Query(),
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    """Return one material's country finance/CBU row."""
    validate_country_access(session, user.name, user.role, country)
    rows = repo.list_country_material_finance(
        session,
        country,
        allowed_brands=ordering_brands(session, user),
        material_codes=[material_code],
    )
    if not rows:
        raise HTTPException(status_code=404, detail="Material finance row not found")
    return rows[0]


@router.patch("/material-skus/{material_code}/country-finance")
def patch_material_sku_country_finance(
    material_code: str,
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    """Save CBU fields, including any explicit FOB change, within the assigned scope."""
    country = clean_text(body.get("countryCode") or body.get("country_code")).upper()
    if not country:
        raise HTTPException(status_code=400, detail="countryCode is required")
    validate_country_access(session, user.name, user.role, country)

    period_id = None
    if "periodId" in body:
        try:
            period_id = UUID(str(body["periodId"]))
        except ValueError as exc:
            raise HTTPException(400, "Invalid FOB period") from exc
        if "fobEur" in body:
            raise HTTPException(400, "Edit the dated FOB in BOM Admin, not CBU")
    values: dict = {}
    for db_field, api_field in repo.FINANCE_NUMERIC_FIELDS.items():
        if api_field in body:
            values[db_field] = _optional_float_from_body(body, api_field)
    if "memo" in body:
        values["memo"] = clean_text(body.get("memo")) or None
    if "sourcePayload" in body:
        payload = body.get("sourcePayload")
        values["source_payload_json"] = payload if isinstance(payload, dict) else None
    values["source_mode"] = clean_text(body.get("sourceMode") or "manual")

    if len(values) == 1 and "source_mode" in values:
        raise HTTPException(status_code=400, detail="No finance fields provided")

    result = repo.upsert_country_material_finance(
        session,
        country,
        material_code,
        values,
        period_id=period_id,
        updated_by=user.name,
        allowed_brands=ordering_brands(session, user),
    )
    if result is None:
        raise HTTPException(status_code=404, detail="Material code not found")
    session.commit()
    return result


@router.patch("/material-skus/{material_code}/lifecycle")
def patch_sku_lifecycle(
    material_code: str,
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    """Preview or update lifecycle dates for every colour in a BOM template."""
    _validate_material_template_access(session, user, material_code)
    anchor = repo.get_sku_by_material_code_any_status(session, material_code)
    if anchor is None:
        raise HTTPException(status_code=404, detail="Material code not found")
    if body.get("previewOnly") is not True and "periodEnds" in body:
        session.refresh(anchor, with_for_update=True)
    current_from, current_to = repo.get_lifecycle_dates(anchor)
    effective_from = (
        _parse_lifecycle_date(body.get("effectiveFrom"), "effectiveFrom")
        if "effectiveFrom" in body
        else current_from
    )
    effective_to = (
        _parse_lifecycle_date(
            body.get("effectiveTo"),
            "effectiveTo",
            end_of_month=True,
        )
        if "effectiveTo" in body
        else current_to
    )
    try:
        preview = repo.preview_bom_template_lifecycle_update(
            session,
            material_code,
            effective_from,
            effective_to,
            allowed_countries=ordering_countries(session, user),
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if body.get("previewOnly") is True:
        return preview
    changes = body.get("periodEnds")
    if preview["affectedPeriods"] and changes is None:
        raise HTTPException(
            status_code=409,
            detail={
                "code": "template_lifecycle_fob_period_conflict",
                "message": "Country FOB periods exceed the proposed template lifecycle.",
                "messageZh": "国家 FOB 区间超出拟议的模板生命周期。",
                "preview": preview,
            },
        )
    ends: dict[str, tuple[int, date | None]] = {}
    if changes is not None:
        if not isinstance(changes, dict) or not changes:
            raise HTTPException(400, "Expected price period end dates.")
        if any(not item["canEdit"] for item in preview["affectedPeriods"]):
            raise HTTPException(403, "Country access required for all affected price periods.")
        for key, item in changes.items():
            if not isinstance(item, dict) or type(item.get("rowVersion")) is not int:
                raise HTTPException(400, "Price period version is required.")
            if "validTo" not in item:
                raise HTTPException(400, "Price period end date is required.")
            end = _parse_iso_date(item["validTo"], "validTo", required=item["validTo"] is not None)
            ends[key] = (item["rowVersion"], end)
    try:
        if ends:
            repo.sync_lifecycle_periods(session, preview, ends, user.name)
        result = repo.update_bom_template_lifecycle(
            session,
            material_code=material_code,
            lifecycle_status=body.get("lifecycleStatus", "active"),
            effective_from=effective_from,
            effective_to=effective_to,
            expected_version=body.get("rowVersion", 1),
        )
    except RuntimeError as exc:
        session.rollback()
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        session.rollback()
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if result is None:
        session.rollback()
        sku = repo.get_sku_by_material_code_any_status(session, material_code)
        if not sku:
            raise HTTPException(status_code=404, detail="Material code not found")
        raise HTTPException(status_code=409, detail="Concurrent update conflict")
    session.commit()
    return result


@router.delete("/material-skus/{material_code}")
def delete_material_sku(
    material_code: str,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("admin")),
) -> dict:
    """Hard-delete a material SKU and its FOB records (admin only)."""
    result = _delete_material_sku_records(session, material_code)
    session.commit()
    return result


def _delete_material_sku_records(session: Session, material_code: str) -> dict:
    existing_sku = repo.get_sku_by_material_code_any_status(session, material_code)
    bom_template = existing_sku.bom_template if existing_sku else None
    deleted = repo.delete_sku(session, material_code)
    if not deleted:
        raise HTTPException(status_code=404, detail="Material code not found")
    # Also clean up FOB and finance records
    from sqlalchemy import delete as sa_delete
    from app.db.models import CountryMaterialFinance, CountrySkuFobResolved
    session.execute(
        sa_delete(CountrySkuFobResolved).where(
            CountrySkuFobResolved.material_code == material_code
        )
    )
    session.execute(
        sa_delete(CountryMaterialFinance).where(
            CountryMaterialFinance.material_code == material_code
        )
    )
    deleted_template_finance = repo.delete_orphan_template_finance(session, bom_template)
    return {
        "materialCode": material_code,
        "deleted": True,
        "deletedTemplateFinance": deleted_template_finance,
    }


@router.delete("/material-skus")
def delete_material_skus_bulk(
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("admin")),
) -> dict:
    """Hard-delete many material SKUs and their FOB records in one transaction."""
    material_codes = body.get("materialCodes") or body.get("material_codes")
    if not isinstance(material_codes, list) or not material_codes:
        raise HTTPException(status_code=400, detail="materialCodes must be a non-empty list")
    if len(material_codes) > 200:
        raise HTTPException(status_code=400, detail="materialCodes is limited to 200 rows")
    normalized_codes = []
    for index, code in enumerate(material_codes):
        material_code = clean_text(code).upper()
        if not material_code:
            raise HTTPException(status_code=400, detail=f"materialCodes[{index}] is required")
        normalized_codes.append(material_code)
    results = [_delete_material_sku_records(session, material_code) for material_code in normalized_codes]
    session.commit()
    return {"deleted": len(results), "items": results}


@router.patch("/material-skus/{material_code}/fob")
def patch_sku_fob(
    material_code: str,
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    """Update or create FOB for a material code in a specific country. Send null or blank to clear."""
    _validate_material_access(session, user, [material_code])
    country = clean_text(body.get("countryCode") or body.get("country_code")).upper()
    if not country:
        raise HTTPException(status_code=400, detail="countryCode is required")
    validate_country_access(session, user.name, user.role, country)
    if "finalFobEur" not in body and "baseFobEur" not in body:
        raise HTTPException(status_code=400, detail="baseFobEur is required")
    if not repo.get_sku_by_material_code_any_status(session, material_code):
        raise HTTPException(status_code=404, detail="Material code not found")

    fob_raw = body.get("finalFobEur") if "finalFobEur" in body else body.get("baseFobEur")
    fob_val = _parse_fob_value(fob_raw)
    pt_code = body.get("paymentTermCode")
    remark_provided = "remark" in body
    remark = clean_text(body.get("remark")) if remark_provided else None
    try:
        result = repo.update_sku_fob_for_country(
            session,
            material_code,
            country,
            fob_val,
            pt_code,
            remark=remark,
            update_remark=remark_provided,
        )
    except ValueError as exc:
        session.rollback()
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if fob_val is None:
        session.commit()
        return {
            "materialCode": material_code,
            "countryCode": country,
            "finalFobEur": None,
            "paymentTermCode": pt_code,
            "remark": None if remark_provided else remark,
            "cleared": True,
        }
    if result is None:
        raise HTTPException(status_code=404, detail="Could not update FOB")
    session.commit()
    return {
        "materialCode": result.material_code,
        "countryCode": result.country_code,
        "baseFobEur": float(result.base_fob_eur) if result.base_fob_eur is not None else None,
        "colourSurchargeEur": float(result.colour_surcharge_eur) if result.colour_surcharge_eur is not None else None,
        "finalFobEur": float(result.final_fob_eur) if result.final_fob_eur is not None else None,
        "paymentTermCode": result.payment_term_code,
        "fobSourceMode": result.fob_source_mode,
        "fobSourceCountryCode": result.fob_source_country_code,
        "remark": result.remark,
    }


@router.post("/material-skus/fobs/bulk")
def patch_sku_fobs_bulk(
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("admin")),
) -> dict:
    """Update or clear many material-country FOB cells in one transaction."""
    updates = body.get("updates")
    if not isinstance(updates, list) or not updates:
        raise HTTPException(status_code=400, detail="updates must be a non-empty list")
    if len(updates) > 500:
        raise HTTPException(status_code=400, detail="updates is limited to 500 rows")

    normalized_updates: list[dict] = []
    missing_materials: list[str] = []
    for index, update_body in enumerate(updates):
        if not isinstance(update_body, dict):
            raise HTTPException(status_code=400, detail=f"updates[{index}] must be an object")
        material_code = clean_text(update_body.get("materialCode") or update_body.get("material_code")).upper()
        country = clean_text(update_body.get("countryCode") or update_body.get("country_code")).upper()
        if not material_code or not country:
            raise HTTPException(status_code=400, detail=f"updates[{index}] materialCode and countryCode are required")
        if len(country) != 2:
            raise HTTPException(status_code=400, detail=f"updates[{index}] countryCode must be 2 letters")
        if "finalFobEur" not in update_body and "baseFobEur" not in update_body:
            raise HTTPException(status_code=400, detail=f"updates[{index}] baseFobEur is required")
        if not repo.get_sku_by_material_code_any_status(session, material_code):
            missing_materials.append(material_code)
            continue
        fob_raw = update_body.get("finalFobEur") if "finalFobEur" in update_body else update_body.get("baseFobEur")
        normalized_updates.append({
            "materialCode": material_code,
            "countryCode": country,
            "finalFobEur": _parse_fob_value(fob_raw),
            "paymentTermCode": update_body.get("paymentTermCode"),
        })

    if missing_materials:
        raise HTTPException(
            status_code=404,
            detail=f"Material code not found: {', '.join(sorted(set(missing_materials))[:5])}",
        )

    _validate_material_access(session, user, [item["materialCode"] for item in normalized_updates])
    for country in {item["countryCode"] for item in normalized_updates}:
        validate_country_access(session, user.name, user.role, country)
    updated = 0
    cleared = 0
    unchanged = 0
    for update_body in normalized_updates:
        try:
            result = repo.update_sku_fob_for_country(
                session,
                update_body["materialCode"],
                update_body["countryCode"],
                update_body["finalFobEur"],
                update_body["paymentTermCode"],
            )
        except ValueError as exc:
            session.rollback()
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if result is None:
            unchanged += 1
        elif update_body["finalFobEur"] is None:
            cleared += 1
        else:
            updated += 1
    session.commit()
    return {
        "updated": updated,
        "cleared": cleared,
        "unchanged": unchanged,
        "total": len(normalized_updates),
    }


@router.delete("/countries/{country}/fobs")
def delete_country_fobs(
    country: str,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("admin")),
) -> dict:
    """Soft-delete a BOM country column, including phases, without changing values."""
    country_code = clean_text(country).upper()
    if not country_code:
        raise HTTPException(status_code=400, detail="country is required")
    if len(country_code) != 2:
        raise HTTPException(status_code=400, detail="Country code must be 2 letters")
    validate_country_access(session, user.name, user.role, country_code)
    cleared = repo.clear_country_fobs(session, country_code, allowed_brands=ordering_brands(session, user))
    session.commit()
    return {"countryCode": country_code, "cleared": cleared}


@router.get("/countries/fob-trash")
def list_country_fob_trash(
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("admin")),
) -> dict:
    """List soft-deleted BOM FOB country columns available for restore or purge."""
    return {"items": repo.list_country_fob_trash(session, allowed_brands=ordering_brands(session, user),
                                               allowed_countries=ordering_countries(session, user))}


@router.post("/countries/{country}/fobs/restore")
def restore_country_fobs(
    country: str,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("admin")),
) -> dict:
    """Restore one soft-deleted BOM FOB country column from trash."""
    country_code = clean_text(country).upper()
    if not country_code:
        raise HTTPException(status_code=400, detail="country is required")
    if len(country_code) != 2:
        raise HTTPException(status_code=400, detail="Country code must be 2 letters")
    validate_country_access(session, user.name, user.role, country_code)
    result = repo.restore_country_fobs_from_trash(session, country_code, allowed_brands=ordering_brands(session, user))
    session.commit()
    return result


@router.delete("/countries/{country}/fobs/trash")
def purge_country_fob_trash(
    country: str,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("admin")),
) -> dict:
    """Permanently delete trashed BOM FOB rows for one country."""
    country_code = clean_text(country).upper()
    if not country_code:
        raise HTTPException(status_code=400, detail="country is required")
    if len(country_code) != 2:
        raise HTTPException(status_code=400, detail="Country code must be 2 letters")
    validate_country_access(session, user.name, user.role, country_code)
    purged = repo.purge_country_fob_trash(session, country_code, allowed_brands=ordering_brands(session, user))
    session.commit()
    return {"countryCode": country_code, "purged": purged}


@router.post("/countries/copy-fobs")
def copy_country_fobs(
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("admin")),
) -> dict:
    """Copy active material FOB rows from one country to another."""
    source = clean_text(body.get("sourceCountryCode")).upper()
    target = clean_text(body.get("targetCountryCode")).upper()
    overwrite_existing = _body_bool(body.get("overwriteExisting"))
    if not source or not target:
        raise HTTPException(
            status_code=400,
            detail="sourceCountryCode and targetCountryCode are required",
        )
    if len(source) != 2 or len(target) != 2:
        raise HTTPException(status_code=400, detail="Country code must be 2 letters")
    if source == target:
        raise HTTPException(status_code=400, detail="Source and target countries must differ")

    validate_country_access(session, user.name, user.role, source)
    validate_country_access(session, user.name, user.role, target)
    result = repo.copy_country_fobs(
        session,
        source,
        target,
        overwrite_existing=overwrite_existing,
        changed_by=user.name,
        allowed_brands=ordering_brands(session, user),
    )
    if result["sourceRows"] == 0:
        raise HTTPException(status_code=404, detail=f"No active FOB rows found for {source}")
    session.commit()
    return result


@router.post("/countries/adjust-fobs")
def adjust_country_fobs(
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("admin")),
) -> dict:
    """Apply a fixed EUR delta to all active material FOB rows for one country."""
    country = clean_text(body.get("countryCode")).upper()
    delta_raw = body.get("deltaEur")
    if not country:
        raise HTTPException(status_code=400, detail="countryCode is required")
    if len(country) != 2:
        raise HTTPException(status_code=400, detail="Country code must be 2 letters")
    try:
        delta = round(float(delta_raw), 2)
    except (TypeError, ValueError) as exc:
        raise HTTPException(status_code=400, detail="deltaEur must be a number") from exc
    if delta == 0:
        raise HTTPException(status_code=400, detail="deltaEur must not be zero")

    validate_country_access(session, user.name, user.role, country)
    result = repo.adjust_country_fobs(
        session,
        country,
        delta,
        changed_by=user.name,
        allowed_brands=ordering_brands(session, user),
    )
    if result["rows"] == 0:
        raise HTTPException(status_code=404, detail=f"No active FOB rows found for {country}")
    session.commit()
    return result


@router.post("/material-skus")
def create_material_sku(
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("admin")),
) -> dict:
    """Create a new material SKU manually (BOM Admin)."""
    from uuid import uuid4
    from app.db.models import MaterialSkuMaster

    material_code = clean_text(body.get("materialCode")).upper()
    brand = normalize_brand(body.get("brand"))
    model_name = normalize_brand_text(body.get("modelName"))
    version = clean_text(body.get("version"))
    colour = clean_text(body.get("colour"))
    colour_code = clean_text(body.get("colourCode")).upper()
    colour_type = clean_text(body.get("colourType")) or "single"
    powertrain = clean_text(body.get("powertrain"))
    if not powertrain:
        raise HTTPException(status_code=400, detail="Choose a powertrain / 请选择动力类型")
    bom_template = clean_text(body.get("bomTemplate")).upper() or material_code
    source_bom_template = clean_text(body.get("sourceBomTemplate")).upper()
    source_material_code = clean_text(body.get("sourceMaterialCode")).upper()
    automatic_fobs = bool(body.get("automaticFobs"))
    colour_tier = clean_text(body.get("colourTier")).lower()
    if not colour_tier:
        raise HTTPException(status_code=400, detail="colourTier is required")
    if colour_tier not in {"single", "dual", "special"}:
        raise HTTPException(status_code=400, detail="colourTier must be single, dual, or special")
    lifecycle_status = clean_text(body.get("lifecycleStatus") or "active").lower() or "active"
    if lifecycle_status not in {"active", "phase_out", "historical"}:
        raise HTTPException(
            status_code=400,
            detail="lifecycleStatus must be active, phase_out or historical",
        )
    effective_from = _parse_lifecycle_date(body.get("effectiveFrom"), "effectiveFrom")
    effective_to = _parse_lifecycle_date(
        body.get("effectiveTo"),
        "effectiveTo",
        end_of_month=True,
    )
    interior_color_name = clean_text(body.get("interiorColorName")) or None
    edition_tag = clean_text(body.get("editionTag")) or None
    fob_updates = body.get("fobs") or []
    if not isinstance(fob_updates, list):
        raise HTTPException(status_code=400, detail="fobs must be a list")

    try:
        resolved_colour = repo.resolve_colour_attributes(
            session,
            brand,
            colour_code,
            colour_name=colour,
            colour_hex=body.get("colourHex"),
            colour_hex_supplied="colourHex" in body,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    colour = clean_text(resolved_colour["colourName"])
    colour_hex = resolved_colour["colourHex"]

    missing = [
        label
        for label, value in (
            ("materialCode", material_code),
            ("brand", brand),
            ("modelName", model_name),
            ("version", version),
            ("colour", colour),
            ("colourCode", colour_code),
        )
        if not value
    ]
    if missing:
        raise HTTPException(
            status_code=400,
            detail=f"Missing required fields: {', '.join(missing)}",
        )
    if automatic_fobs and not source_material_code:
        raise HTTPException(status_code=400, detail="sourceMaterialCode is required for automaticFobs")
    if automatic_fobs and fob_updates:
        raise HTTPException(
            status_code=400,
            detail="automaticFobs cannot be combined with explicit fobs",
        )

    if repo.get_sku_by_material_code_any_status(session, material_code):
        raise HTTPException(status_code=409, detail=f"Material code already exists: {material_code}")

    baseline = repo.get_latest_baseline(session)
    if baseline is None:
        baseline = repo.create_baseline_version(
            session=session,
            source_file_name="manual_admin",
            source_file_hash=None,
            baseline_name="manual_admin",
            published_by=user.name,
        )
        session.flush()

    template_rows = repo.list_bom_template_skus(
        session,
        bom_template,
        baseline.baseline_version_id,
    )
    if template_rows:
        template_boundaries = {
            repo.get_lifecycle_dates(row)
            for row in template_rows
        }
        if len(template_boundaries) != 1:
            raise HTTPException(
                status_code=409,
                detail="BOM template lifecycle is inconsistent across colour SKUs",
            )
        effective_from, effective_to = next(iter(template_boundaries))
        lifecycle_status = repo.resolve_effective_lifecycle_status(
            template_rows[0],
            date.today(),
        )
        if lifecycle_status == "not_yet_active":
            lifecycle_status = "active"
    if (
        effective_from is not None
        and effective_to is not None
        and effective_to < effective_from
    ):
        raise HTTPException(
            status_code=400,
            detail="effectiveTo must be on or after effectiveFrom",
        )

    sku = MaterialSkuMaster(
        material_sku_id=uuid4(),
        material_code=material_code,
        brand=brand,
        model_name=model_name,
        version=version,
        exterior_color_name=colour,
        exterior_color_code=colour_code,
        exterior_color_type=colour_type,
        bom_template=bom_template,
        powertrain=powertrain,
        colour_hex=colour_hex,
        colour_tier=colour_tier,
        interior_color_name=interior_color_name,
        edition_tag=edition_tag,
        remark=clean_text(body.get("remark")) or None,
        lifecycle_status=lifecycle_status,
        effective_from_date=effective_from,
        effective_to_date=effective_to,
        is_active=True,
        is_published=False,
        baseline_version_id=baseline.baseline_version_id,
    )
    effective_status = repo.resolve_effective_lifecycle_status(sku, date.today())
    sku.lifecycle_status = (
        effective_status if effective_status != "not_yet_active" else "active"
    )
    sku.is_active = effective_status in {"active", "phase_out"}
    session.add(sku)
    if (
        "colourHex" in body
        and colour_hex
        and repo.uses_shared_colour_standard(sku)
        and not repo.is_placeholder_colour_name(colour, colour_code)
    ):
        session.flush()
        repo.upsert_colour_standard_from_sku(
            session,
            brand,
            colour_code,
            colour,
            colour_hex,
        )
    automatic_fob_result: dict[str, object] = {
        "sourceMaterialCode": source_material_code,
        "materialCode": material_code,
        "rows": 0,
        "created": 0,
        "skippedNoBase": 0,
        "skippedAmbiguous": 0,
        "skippedMissingTier": 0,
        "skippedMissingRule": 0,
        "details": [],
    }
    if automatic_fobs:
        session.flush()
        automatic_fob_result = repo.initialize_sku_fobs_from_source(
            session,
            material_code,
            source_material_code,
            changed_by=user.name,
        )
    copied_finance_rows = repo.copy_country_material_finance_template(
        session,
        source_bom_template,
        bom_template,
        updated_by=user.name,
    )
    fobs_created = 0
    for index, fob_body in enumerate(fob_updates):
        if not isinstance(fob_body, dict):
            raise HTTPException(status_code=400, detail=f"fobs[{index}] must be an object")
        country = clean_text(fob_body.get("countryCode") or fob_body.get("country_code")).upper()
        if not country:
            raise HTTPException(status_code=400, detail=f"fobs[{index}] countryCode is required")
        if len(country) != 2:
            raise HTTPException(status_code=400, detail=f"fobs[{index}] countryCode must be 2 letters")
        if "finalFobEur" not in fob_body and "baseFobEur" not in fob_body:
            raise HTTPException(status_code=400, detail=f"fobs[{index}] baseFobEur is required")
        fob_raw = fob_body.get("finalFobEur") if "finalFobEur" in fob_body else fob_body.get("baseFobEur")
        fob_value = _parse_fob_value(fob_raw)
        if fob_value is None:
            continue
        try:
            repo.update_sku_fob_for_country(
                session,
                material_code,
                country,
                fob_value,
                fob_body.get("paymentTermCode"),
                remark=clean_text(fob_body.get("remark")) if "remark" in fob_body else None,
                update_remark="remark" in fob_body,
            )
        except ValueError as exc:
            session.rollback()
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        fobs_created += 1
    try:
        session.commit()
    except IntegrityError as exc:
        session.rollback()
        raise HTTPException(
            status_code=409,
            detail=f"Could not create material SKU: {material_code}",
        ) from exc
    return {
        "materialCode": sku.material_code,
        "id": str(sku.material_sku_id),
        "colourName": sku.exterior_color_name,
        "colourHex": sku.colour_hex,
        "copiedFinanceRows": copied_finance_rows,
        "fobsCreated": fobs_created,
        "automaticFobs": automatic_fob_result,
    }


@router.patch("/material-skus/{material_code}/metadata")
def patch_sku_metadata(
    material_code: str,
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    """Update shared product metadata for one or more material SKUs."""
    _validate_material_access(session, user, [material_code, *(body.get("materialCodes") or [])])
    if "brand" in body:
        validate_brand_access(session, user, body["brand"])
    material_codes_raw = body.get("materialCodes")
    material_codes = (
        [code for code in (clean_text(item).upper() for item in material_codes_raw) if code]
        if isinstance(material_codes_raw, list)
        else []
    )
    base_code = clean_text(material_code).upper()
    if base_code and base_code not in material_codes:
        material_codes.insert(0, base_code)

    values = {
        "brand": body.get("brand") if "brand" in body else None,
        "model_name": body.get("modelName") if "modelName" in body else None,
        "version": clean_text(body.get("version")) if "version" in body else None,
        "powertrain": clean_text(body.get("powertrain")) if "powertrain" in body else None,
    }
    if all(value is None for value in values.values()):
        raise HTTPException(status_code=400, detail="No metadata fields provided")
    blank_fields = [
        field
        for field, value in (
            ("brand", values["brand"]),
            ("modelName", values["model_name"]),
            ("version", values["version"]),
            ("powertrain", values["powertrain"]),
        )
        if value is not None and not clean_text(value)
    ]
    if blank_fields:
        raise HTTPException(
            status_code=400,
            detail=f"Blank metadata fields: {', '.join(blank_fields)}",
        )

    try:
        if "remark" in body:
            versions = body.get("rowVersions")
            if not isinstance(versions, dict):
                raise HTTPException(status_code=400, detail="rowVersions are required when saving remarks")
            remark = clean_text(body.get("remark"))
            for code in material_codes:
                sku = repo.get_sku_by_material_code_any_status(session, code)
                if sku is None:
                    raise HTTPException(status_code=404, detail="SKU not found")
                if clean_text(sku.remark) == remark:
                    continue
                expected_version = versions.get(code)
                if not isinstance(expected_version, int):
                    raise HTTPException(status_code=409, detail="Product remark changed; refresh before saving")
                update_remark(session, code, remark, user.name, expected_version)
        updated = repo.update_sku_metadata(session, material_codes, **values)
        if updated == 0:
            raise HTTPException(status_code=404, detail="SKU not found")
        sku = repo.get_sku_by_material_code_any_status(session, base_code)
        if sku is None:
            raise HTTPException(status_code=404, detail="SKU not found")
        product_fields = {
            "brand": sku.brand, "modelName": sku.model_name,
            "version": sku.version, "powertrain": repo._extract_canonical_powertrain(sku),
        }
        session.commit()
        return {"materialCodes": material_codes, "updated": updated, "productFields": product_fields}
    except HTTPException:
        session.rollback()
        raise
    except ValueError as exc:
        session.rollback()
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.get("/bom-admin")
def get_bom_admin(
    brand: str | None = Query(default=None),
    search: str | None = Query(default=None),
    country: str | None = Query(default=None),
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    """Return BOM data with FOB per country, for the BOM admin panel."""
    permitted_countries = ordering_countries(session, user)
    permitted_brands = ordering_brands(session, user)
    items, countries, fob_conflicts = repo.list_bom_with_fob(
        session,
        allowed_brands=permitted_brands,
        allowed_countries=permitted_countries,
        brand=brand,
        search=search,
        country_code=country,
        include_conflicts=True,
    )
    return {
        "items": items,
        "countries": countries,
        "brands": sorted({brand_name for raw in repo.list_distinct_brands(session, include_inactive=True)
                          if (brand_name := normalize_brand(raw))
                          and (permitted_brands is None or brand_name in permitted_brands)}),
        "activeFobCountries": [code for code in repo.list_active_fob_country_codes(session)
                               if permitted_countries is None or code in permitted_countries],
        "fobConflicts": fob_conflicts,
    }


@router.post("/bom-admin/export")
def export_bom_admin(
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> StreamingResponse:
    """Export the managed BOM/material master as a human-readable XLSX."""
    country_code = clean_text(body.get("countryCode")).upper() or None
    reference_date = _parse_iso_date(body.get("referenceDate"), "referenceDate") or date.today()
    reference_month = clean_text(body.get("referenceMonth"))
    order_list = body.get("format") == "orderList"
    if order_list and (not reference_month or not country_code):
        raise HTTPException(400, "Select one country and one month for the Order List")
    if reference_month:
        try:
            first = date.fromisoformat(reference_month + "-01")
            reference_date = first.replace(day=monthrange(first.year, first.month)[1])
        except ValueError as exc:
            raise HTTPException(400, "referenceMonth must be YYYY-MM / 请选择有效年月") from exc
        if body.get("referenceDate"):
            raise HTTPException(400, "Choose referenceMonth or referenceDate, not both")
    if country_code is not None and len(country_code) != 2:
        raise HTTPException(status_code=400, detail="countryCode must be a two-letter code")

    if country_code:
        validate_country_access(session, user.name, user.role, country_code)
    items, countries = repo.list_bom_with_fob(session, limit=5000, allowed_brands=ordering_brands(session, user),
                                             allowed_countries=ordering_countries(session, user))
    items = prepare_bom_export_rows(session, items, [country_code] if country_code else countries, reference_date,
                                    whole_month=bool(reference_month), order_list=order_list)
    try:
        workbook = build_bom_admin_workbook(
            items,
            countries,
            country_code=country_code,
            reference_date=reference_date,
            order_list=order_list,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    scope = country_code or "ALL"
    prefix = "Order_List" if order_list else "BOM_Admin_Material_Master"
    file_name = f"{prefix}_{scope}{'_' + reference_month if reference_month else ''}.xlsx"
    return StreamingResponse(
        workbook,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="{file_name}"'},
    )


@router.get("/material-skus-admin")
def list_material_skus_admin(
    country: str | None = Query(default=None),
    brand: str | None = Query(default=None),
    search: str | None = Query(default=None),
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    """List all SKUs for the BOM admin panel."""
    rows = repo.list_all_material_skus_for_admin(
        session, country_code=country, brand=brand, search=search,
        allowed_brands=ordering_brands(session, user),
    )
    return {
        "items": [
            {
                "materialCode": r.material_code,
                "brand": r.brand,
                "modelName": r.model_name,
                "version": r.version,
                "colour": r.exterior_color_name or "",
                "lifecycleStatus": repo.resolve_effective_lifecycle_status(r, date.today()),
                "isActive": r.is_active,
                "effectiveFrom": repo.get_lifecycle_dates(r)[0].isoformat() if repo.get_lifecycle_dates(r)[0] else None,
                "effectiveTo": repo.get_lifecycle_dates(r)[1].isoformat() if repo.get_lifecycle_dates(r)[1] else None,
                "rowVersion": r.row_version,
            }
            for r in rows
        ],
    }


@router.get("/material-timeline")
def get_material_timeline(
    country: str = Query(min_length=2, max_length=2),
    session: Session = Depends(get_db_session),
    user=Depends(require_roles("order_filler", "editor", "admin", "developer")),
    include_wvta: bool = False,
    include_notices: bool = False,
) -> dict:
    country = country.strip().upper()
    validate_country_access(session, user.name, user.role, country)
    if include_notices:
        account = session.query(User).filter(User.username == user.name).first()
        if not account:
            raise HTTPException(403, "Account required / 需要真实账号")
    result = build_material_timeline(session, country, allowed_brands=ordering_brands(session, user))
    if include_notices:
        result["notices"] = material_notices(session, result, user_id=account.id, username=user.name)
    if include_wvta:
        result["wvtaReference"] = read_wvta_reference(country, result["nodes"])
    return result


@router.get("/material-timeline/search")
def search_material_timeline(
    countries: str = Query(min_length=2, max_length=239),
    search: str = Query(min_length=1, max_length=160),
    session: Session = Depends(get_db_session),
    user=Depends(require_roles("order_filler", "editor", "admin", "developer")),
) -> dict:
    """Search all selected markets once; never return BOM prices or administrator details."""
    codes = {code.strip().upper() for code in countries.split(",")}
    if any(len(code) != 2 or not code.isalpha() for code in codes) or not search.strip():
        raise HTTPException(400, "Choose valid countries and enter a search term.")
    for code in sorted(codes):
        validate_country_access(session, user.name, user.role, code)
    matches = repo.list_all_material_skus_for_admin(
        session, country_code=codes, search=search.strip(), allowed_brands=ordering_brands(session, user), limit=None,
        positive_fob_only=True,
    )
    return {"materialCodes": [sku.material_code for sku in matches if sku.bom_template]}


@router.post("/wvta-reference")
def post_wvta_reference(
    body: dict,
    user=Depends(require_roles("admin", "developer")),
) -> dict:
    return set_wvta_reference(str(body.get("uploadId") or ""), triggered_by=user.name,
                              expected_sha256=str(body.get("sha256") or ""))


@router.get("/material-replacements")
def get_material_replacements(
    bom_template: str | None = Query(default=None, alias="bomTemplate"),
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    if not bom_template:
        raise HTTPException(400, "Choose a model base / 请从具体Model物料进入关联维护")
    return replacement_catalog(session, ordering_brands(session, user), bom_template.strip().upper())


@router.put("/material-replacements")
def put_material_replacement(
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("editor")),
) -> dict:
    brand = str(body.get("brand") or "").strip().upper()
    validate_brand_access(session, user, brand)
    source = str(body.get("from") or "").strip().upper()
    target = str(body.get("to") or "").strip().upper() or None
    if not isinstance(body.get("rowVersion"), int) or isinstance(body["rowVersion"], bool):
        raise HTTPException(400, "rowVersion is required")
    result = save_replacement(session, brand=brand, source=source, target=target,
        note=str(body.get("note") or ""), expected_version=body["rowVersion"],
        actor=user.name, allowed_brands=ordering_brands(session, user))
    session.commit()
    return result


@router.get("/material-notices")
def get_material_notices(
    country: str = Query(min_length=2, max_length=2),
    session: Session = Depends(get_db_session),
    user=Depends(require_roles("order_filler", "editor", "admin", "developer")),
) -> dict:
    result = get_material_timeline(country, session, user, include_notices=True)
    return {"countryCode": result["countryCode"], "notices": result["notices"]}


@router.put("/material-notices/{notice_key}/read")
def put_material_notice_read(
    notice_key: str, body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_roles("order_filler", "editor", "admin", "developer")),
) -> dict:
    country = str(body.get("country") or "").strip().upper()
    if not isinstance(body.get("read"), bool):
        raise HTTPException(400, "read must be true or false")
    current = get_material_notices(country, session, user)
    account = session.query(User).filter(User.username == user.name).first()
    acknowledge_material_notice(session, key=notice_key, user_id=account.id,
                               notices=current["notices"], read=body["read"])
    session.commit()
    return {"read": body["read"]}


@router.get("/material-lifecycle")
def get_lifecycle(
    country: str,
    material_code: str = "",
    product_identity: str = "",
    session: Session = Depends(get_db_session),
    user=Depends(require_roles("order_filler", "editor", "admin")),
) -> list[dict]:
    validate_country_access(session, user.name, user.role, country)
    rows = []
    if product_identity:
        rows = repo.list_lifecycle_for_product(session, country, product_identity)
    elif material_code:
        _validate_material_access(session, user, [material_code])
        rows = repo.get_material_lifecycle(session, country, material_code)
    allowed = ordering_brands(session, user)
    if allowed is not None:
        skus = repo.get_skus_by_material_codes_any_status(session, [row.material_code for row in rows])
        rows = [row for row in rows if row.material_code in skus and
                str(skus[row.material_code].brand or "").upper() in allowed]
    return [
        {
            "lifecycleId": str(r.lifecycle_id),
            "countryCode": r.country_code,
            "materialCode": r.material_code,
            "productIdentity": r.product_identity,
            "validFrom": r.valid_from.isoformat() if r.valid_from else None,
            "validTo": r.valid_to.isoformat() if r.valid_to else None,
            "lifecycleStatus": r.lifecycle_status,
            "replacedByCode": r.replaced_by_code,
            "remark": r.remark,
        }
        for r in rows
    ]


# ── Payment Term Admin ──────────────────────────────────────────────


@router.get("/payment-terms/countries")
def list_country_payment_term_admin(
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("admin")),
) -> dict:
    """Return all payment term records (active + historical) for Admin panel."""
    rows = repo.list_all_payment_terms(session)
    return {
        "items": [
            {
                "id": str(r.country_payment_term_id),
                "countryCode": r.country_code,
                "countryName": r.country_name,
                "paymentTermCode": r.payment_term_code,
                "paymentMethod": r.payment_method,
                "lcDays": r.lc_days,
                "validFrom": r.valid_from_month,
                "validTo": r.valid_to_month,
                "isActive": r.is_active,
                "remark": r.remark,
            }
            for r in rows
        ]
    }


def _active_payment_rule(session: Session, code: str) -> PaymentTermPriceRule:
    for rule in repo.list_payment_term_rules(session):
        if rule.payment_term_code == code:
            return rule
    raise HTTPException(status_code=422, detail="Unknown or inactive payment term")


@router.post("/payment-terms/countries")
def create_payment_term(
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("admin")),
) -> dict:
    """Create a new payment term for a country."""
    code = body["countryCode"]
    rule = _active_payment_rule(session, body.get("paymentTermCode", ""))
    if _has_overlap(session, code, body.get("validFrom"), body.get("validTo")):
        raise HTTPException(status_code=409, detail="Overlap with existing active term")
    row = repo.create_payment_term(
        session,
        country_code=code,
        country_name=body.get("countryName", code),
        payment_term_code=rule.payment_term_code,
        payment_method=rule.payment_method,
        lc_days=rule.lc_days,
        valid_from_month=body.get("validFrom"),
        valid_to_month=body.get("validTo"),
        remark=body.get("remark"),
    )
    session.commit()
    _audit(session, code, "create", actor=user.name, new_payment_term_code=row.payment_term_code,
           new_valid_from=row.valid_from_month, new_valid_to=row.valid_to_month)
    session.commit()
    return {"id": str(row.country_payment_term_id)}


@router.patch("/payment-terms/countries/{term_id}")
def update_payment_term(
    term_id: str,
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("admin")),
) -> dict:
    """Update a payment term. If modifying historical months, returns impact."""
    row = session.get(CountryPaymentTermMaster, UUID(term_id))
    if not row:
        raise HTTPException(status_code=404)

    is_correction = body.get("correction", False)
    old_pt = row.payment_term_code
    old_from = row.valid_from_month
    old_to = row.valid_to_month

    if "paymentTermCode" in body:
        rule = _active_payment_rule(session, body["paymentTermCode"])
        row.payment_term_code = rule.payment_term_code
        row.payment_method = rule.payment_method
        row.lc_days = rule.lc_days
    if body.get("validFrom") is not None:
        row.valid_from_month = body["validFrom"] or None
    if body.get("validTo") is not None:
        row.valid_to_month = body["validTo"] or None
    if body.get("remark") is not None:
        row.remark = body["remark"]
    row.is_active = body.get("isActive", row.is_active)

    impact = _check_fob_impact(session, row.country_code, old_pt, row.payment_term_code,
                                row.valid_from_month, row.valid_to_month)

    session.commit()
    action = "correct" if is_correction else "update"
    _audit(session, row.country_code, action, actor=user.name,
           old_payment_term_code=old_pt, new_payment_term_code=row.payment_term_code,
           old_valid_from=old_from, old_valid_to=old_to,
           new_valid_from=row.valid_from_month, new_valid_to=row.valid_to_month,
           impacted_order_months=impact.get("orderMonths", 0))
    session.commit()
    return {"id": str(row.country_payment_term_id), "impact": impact}


@router.post("/payment-terms/countries/{term_id}/close")
def close_payment_term(
    term_id: str,
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("admin")),
) -> dict:
    """End a payment term's validity at a given month."""
    row = session.get(CountryPaymentTermMaster, UUID(term_id))
    if not row:
        raise HTTPException(status_code=404)
    end_month = body.get("endMonth")  # YYYY-MM
    if not end_month:
        raise HTTPException(status_code=400, detail="endMonth required")
    row.valid_to_month = end_month
    if body.get("deactivate"):
        row.is_active = False
    session.commit()
    _audit(session, row.country_code, "close", actor=user.name,
           old_payment_term_code=row.payment_term_code, old_valid_from=row.valid_from_month, old_valid_to=end_month)
    session.commit()
    return {"id": str(row.country_payment_term_id)}


@router.get("/payment-terms/countries/impact")
def check_payment_term_impact(
    country: str,
    oldPaymentTerm: str,
    newPaymentTerm: str,
    validFrom: str = "",
    validTo: str = "",
    session: Session = Depends(get_db_session),
    user=Depends(require_min_role("admin")),
) -> dict:
    """Preview impact of a payment term change on FOB and orders."""
    return _check_fob_impact(session, country, oldPaymentTerm, newPaymentTerm,
                              validFrom, validTo)


def _has_overlap(session: Session, country: str, vf: str | None, vt: str | None) -> bool:
    if not vf:
        return False
    conditions = ["country_code = :c", "is_active = true"]
    params = {"c": country}
    if vt:
        conditions.append("valid_from_month <= :vt AND (valid_to_month IS NULL OR valid_to_month >= :vf)")
        params["vt"] = vt
        params["vf"] = vf
    else:
        conditions.append("(valid_to_month IS NULL OR valid_to_month >= :vf)")
        params["vf"] = vf
    sql = f"SELECT 1 FROM ordering.country_payment_term_master WHERE {' AND '.join(conditions)} LIMIT 1"
    r = session.execute(text(sql), params).fetchone()
    return r is not None


def _check_fob_impact(session: Session, country: str, old_pt: str, new_pt: str,
                      vf: str | None, vt: str | None) -> dict:
    """Count FOB rows and order rows potentially affected by a PT change."""
    months = []
    if vf:
        months = [vf]
        if vt:
            months.append(vt)
    fob_count = 0
    order_count = 0
    if months:
        r = session.execute(
            text("SELECT COUNT(*) FROM ordering.country_sku_fob_resolved "
                 "WHERE country_code=:c AND payment_term_code=:p"),
            {"c": country, "p": old_pt},
        ).fetchone()
        fob_count = r[0] if r else 0
        r = session.execute(
            text("SELECT COUNT(DISTINCT order_year||'-'||LPAD(order_month::text,2,'0')) "
                 "FROM ordering.order_quantity_cell "
                 "WHERE country_code=:c AND order_year||'-'||LPAD(order_month::text,2,'0') BETWEEN :vf AND COALESCE(:vt,:vf)"),
            {"c": country, "vf": vf, "vt": vt or vf},
        ).fetchone()
        order_count = r[0] if r else 0
    return {
        "fobRows": fob_count,
        "orderMonths": order_count,
        "message": (
            f"Changing {country} payment term from {old_pt} to {new_pt}. "
            f"{fob_count} FOB rows, {order_count} order months affected. "
            "Order snapshots WILL NOT be recalculated. "
            "Run FOB Check separately if FOB values need correction."
        ) if (fob_count or order_count) else None,
    }


def _audit(session: Session, country: str, action: str, **kw) -> None:
    session.add(PaymentTermAuditLog(
        country_code=country, action=action, **kw,
    ))


# ── Excel Export ──────────────────────────────────────────────────────


@router.post("/export")
def export_order_genius(
    body: dict,
    session: Session = Depends(get_db_session),
    user=Depends(require_roles("order_filler", "editor", "admin")),
) -> StreamingResponse:
    country = body.get("country", "")
    validate_country_access(session, user.name, user.role, country)
    year = body.get("year", 2026)
    include_hist = body.get("includeHistoricalWithQuantity", True)
    filters = _export_filter_params(body)
    quantities_only = _body_bool(body.get("quantitiesOnly", False))
    try:
        buf = export_matrix(session, country, year, include_hist,
                            allowed_brands=ordering_brands(session, user),
                            **filters,
                            quantities_only=quantities_only)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    from datetime import date as _date
    today = _date.today().strftime("%Y%m%d")
    suffix = _export_filename_suffix(filters)
    filename = f"{country}_{year}_{today}{suffix}.xlsx"
    return StreamingResponse(
        buf,
        media_type=(
            "application/vnd.openxmlformats-officedocument"
            ".spreadsheetml.sheet"
        ),
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


# ── Baseline Versions ─────────────────────────────────────────────────


@router.get("/baselines")
def list_baselines(
    session: Session = Depends(get_db_session),
    _=Depends(require_roles("order_filler", "editor", "admin")),
) -> dict:
    baselines = repo.list_baseline_versions(session)
    return {
        "items": [
            {
                "baselineVersionId": str(b.baseline_version_id),
                "baselineName": b.baseline_name,
                "sourceFileName": b.source_file_name,
                "status": b.status,
                "publishedBy": b.published_by,
                "publishedAtUtc": (
                    b.published_at_utc.isoformat()
                    if b.published_at_utc else None
                ),
                "createdAtUtc": b.created_at_utc.isoformat(),
            }
            for b in baselines
        ],
    }


# ── Order Quantity Import (round-trip: export → edit → re-import) ─────

_IMPORT_SESSION_DIR = PROJECT_ROOT / "04_Processed_data" / "ops" / "order_quantity_imports"


@router.post("/import-quantities/preview")
def preview_quantity_import(
    file: UploadFile = File(...),
    session: Session = Depends(get_db_session),
    user=Depends(require_roles("editor", "admin", "order_filler")),
) -> dict:
    """Upload an exported Order Genius XLSX, parse it, and return a preview diff."""
    import json
    import uuid as _uuid
    import shutil

    _IMPORT_SESSION_DIR.mkdir(parents=True, exist_ok=True)
    import_id = str(_uuid.uuid4())
    tmp_path = _IMPORT_SESSION_DIR / f"{import_id}.xlsx"

    try:
        with tmp_path.open("wb") as f:
            shutil.copyfileobj(file.file, f)
    finally:
        file.file.close()

    try:
        parsed = parse_order_quantity_xlsx(tmp_path)
    except Exception as e:
        tmp_path.unlink(missing_ok=True)
        raise HTTPException(status_code=400, detail=f"Failed to parse file: {e}")

    try:
        validate_country_access(session, user.name, user.role, parsed.country_code)
        _validate_material_access(session, user, [row.material_code for row in parsed.rows])
    except HTTPException:
        tmp_path.unlink(missing_ok=True)
        raise

    if parsed.errors and not parsed.rows:
        tmp_path.unlink(missing_ok=True)
        return {
            "importId": import_id,
            "countryCode": parsed.country_code,
            "year": parsed.year,
            "matchedRows": [],
            "newRows": [],
            "fobChanges": [],
            "totalCells": 0,
            "errorCells": 0,
            "errors": parsed.errors,
            "status": "error",
        }

    preview = preview_order_quantity_import(session, parsed)

    # Save parsed data as JSON for the apply step
    json_path = _IMPORT_SESSION_DIR / f"{import_id}.json"
    rows_data = []
    for row in parsed.rows:
        rows_data.append({
            "material_code": row.material_code,
            "fob_eur": row.fob_eur,
            "model_name": row.model_name,
            "version": row.version,
            "colour": row.colour,
            "cells": [
                {
                    "material_code": c.material_code,
                    "month": c.month,
                    "quantity": c.quantity,
                    "fob_eur": c.fob_eur,
                    "error": c.error,
                }
                for c in row.cells
            ],
            "errors": row.errors,
        })
    with json_path.open("w") as f:
        json.dump({
            "country_code": parsed.country_code,
            "year": parsed.year,
            "rows": rows_data,
        }, f)

    preview["importId"] = import_id
    preview["status"] = "ok" if not preview["errors"] else "warning"
    return preview


@router.post("/import-quantities/{import_id}/apply")
def apply_quantity_import(
    import_id: str,
    session: Session = Depends(get_db_session),
    user=Depends(require_roles("editor", "admin", "order_filler")),
) -> dict:
    """Apply a previously previewed quantity import."""
    import json

    json_path = _IMPORT_SESSION_DIR / f"{import_id}.json"
    xlsx_path = _IMPORT_SESSION_DIR / f"{import_id}.xlsx"

    if not json_path.exists():
        raise HTTPException(status_code=404, detail="Import session not found or expired")

    try:
        with json_path.open() as f:
            data = json.load(f)
    except Exception:
        raise HTTPException(status_code=400, detail="Failed to read import session data")

    validate_country_access(session, user.name, user.role, data.get("country_code", ""))

    from app.services.order_quantity_parser import ImportedQuantityCell, ImportedRow, OrderQuantityImport

    rows = []
    for rd in data["rows"]:
        cells = [
            ImportedQuantityCell(
                material_code=cd["material_code"],
                month=cd["month"],
                quantity=cd["quantity"],
                fob_eur=cd.get("fob_eur"),
                error=cd.get("error", ""),
            )
            for cd in rd["cells"]
        ]
        rows.append(ImportedRow(
            material_code=rd["material_code"],
            fob_eur=rd.get("fob_eur"),
            model_name=rd.get("model_name", ""),
            version=rd.get("version", ""),
            colour=rd.get("colour", ""),
            cells=cells,
            errors=rd.get("errors", []),
        ))

    parsed = OrderQuantityImport(
        country_code=data["country_code"],
        year=data["year"],
        rows=rows,
    )
    _validate_material_access(session, user, [row.material_code for row in rows])
    result = apply_order_quantity_import(session, parsed, user.name)
    session.commit()

    # Cleanup session files
    json_path.unlink(missing_ok=True)
    xlsx_path.unlink(missing_ok=True)

    return {"importId": import_id, "status": "applied", **result}
