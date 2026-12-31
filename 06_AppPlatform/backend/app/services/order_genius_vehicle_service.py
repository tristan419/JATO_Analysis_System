"""Business logic for Order Genius PI vehicle allocation."""

from __future__ import annotations

import re
from calendar import monthrange
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from fastapi import HTTPException
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.db.models import PiOrderHeader, PiOrderLine, PiOrderLineAllocation, PiVehicleUnit
from app.infra import order_genius_repository as og_repo
from app.infra import order_genius_vehicle_repository as repo
from app.services.order_genius_service import resolve_date_effective_fob, resolve_month_effective_fob, update_quantity_cell
from app.services.order_genius_vehicle_exporter import generate_vehicle_allocation_excel, generate_vehicle_pivot_excel
from app.services.vehicle_status_flow_config import get_vehicle_status_flow_config


PI_STATUSES = {
    "draft", "ordered", "in_production", "shipped", "arrived",
    "ready_for_pickup", "closed", "cancelled",
}
ALLOCATION_STATUSES = {"unallocated", "reserved", "allocated", "delivered", "cancelled"}
LOGISTICS_STATUSES = {
    "pending", "in_production", "ready_for_shipping", "on_vessel",
    "arrived_at_port", "in_warehouse", "ready_for_pickup", "delivered",
}
PI_SCOPE_CODE_RE = r"[A-Z0-9]{2,12}"
VIN_CODE_RE = re.compile(r"^[A-HJ-NPR-Z0-9]{17}$")


def build_pi_code(scope_code: str, year: int, month: int, sequence: int) -> str:
    return f"PI-{scope_code.upper()}-{year}{month:02d}-{sequence:03d}"


def build_pi_line_code(pi_code: str, line_sequence: int) -> str:
    return f"{pi_code}-L{line_sequence:02d}"


def build_car_code(country_code: str, year: int, month: int, pi_sequence: int, line_sequence: int, unit_sequence: int) -> str:
    return f"CAR-{country_code.upper()}-{year % 100:02d}{month:02d}-{pi_sequence:03d}-L{line_sequence:02d}-{unit_sequence:04d}"


def parse_pi_code(pi_code: str) -> dict[str, int | str] | None:
    match = re.fullmatch(rf"PI-({PI_SCOPE_CODE_RE})-(\d{{4}})(\d{{2}})-(\d{{3}})", pi_code.strip().upper())
    if not match:
        return None
    return {
        "countryCode": match.group(1),
        "scopeCode": match.group(1),
        "year": int(match.group(2)),
        "month": int(match.group(3)),
        "sequence": int(match.group(4)),
        "orderMonth": f"{match.group(2)}-{match.group(3)}",
    }


def parse_car_code(car_code: str) -> dict[str, int | str] | None:
    match = re.fullmatch(r"CAR-([A-Z]{2})-(\d{2})(\d{2})-(\d{3})-L(\d{2})-(\d{4})", car_code.strip().upper())
    if not match:
        return None
    return {
        "countryCode": match.group(1),
        "yearSuffix": int(match.group(2)),
        "month": int(match.group(3)),
        "piSequence": int(match.group(4)),
        "lineSequence": int(match.group(5)),
        "unitSequence": int(match.group(6)),
    }


def create_pi_header(session: Session, payload: dict[str, Any], username: str) -> dict:
    country = str(payload.get("countryCode") or payload.get("country") or "").upper()
    if not country:
        raise HTTPException(status_code=400, detail="countryCode is required")
    order_year, order_month_num, order_month = _resolve_order_month(payload)
    ordering_account_code = _account_code(payload.get("orderingAccountCode") or country)
    market_country_codes = _market_country_codes(payload.get("marketCountryCodes"), country)
    seq = repo.next_pi_sequence_for_account(session, ordering_account_code, order_month)
    pi_code = build_pi_code(ordering_account_code, order_year, order_month_num, seq)
    header = PiOrderHeader(
        pi_code=pi_code,
        official_pi_no=_clean(payload.get("officialPiNo")),
        country_code=country,
        country_name=_clean(payload.get("countryName")),
        ordering_account_code=ordering_account_code,
        ordering_account_name=_clean(payload.get("orderingAccountName")) or _clean(payload.get("countryName")),
        market_country_codes=market_country_codes,
        shipment_batch_code=_clean(payload.get("shipmentBatchCode")),
        port_of_discharge=_clean(payload.get("portOfDischarge")),
        order_date=_parse_date(payload.get("orderDate")),
        order_month=order_month,
        pi_sequence_no=seq,
        status=_status(payload.get("status"), PI_STATUSES, "draft"),
        remark=_clean(payload.get("remark")),
        created_by=username,
        updated_by=username,
    )
    _apply_header_updates(header, payload, username, allow_status=True)
    repo.add_header(session, header)
    return header_to_dict(header)


def update_pi_header(session: Session, pi_code: str, payload: dict[str, Any], username: str) -> dict:
    header = repo.get_header_by_code(session, pi_code)
    if not header:
        raise HTTPException(status_code=404, detail="PI not found")
    _apply_header_updates(header, payload, username, allow_status=True)
    header.row_version += 1
    session.flush()
    return header_to_dict(header)


def create_pi_line(session: Session, pi_code: str, payload: dict[str, Any], username: str) -> dict:
    header = repo.get_header_by_code(session, pi_code)
    if not header:
        raise HTTPException(status_code=404, detail="PI not found")
    line_seq = int(payload.get("lineSequenceNo") or repo.next_line_sequence(session, header.pi_id))
    material_code = _clean(payload.get("materialCode"))
    pricing_date = _resolve_header_pricing_date(session, header, material_code)
    line_payload = _line_payload_from_material(
        session, header.country_code, material_code, payload, pricing_date=pricing_date,
    )
    line = _build_line(session, header, line_seq, line_payload, username)
    repo.add_line(session, line)
    _add_line_allocations(
        session,
        header,
        line,
        [{"countryCode": header.country_code, "quantity": line.quantity, "fobEur": line.fob_eur}],
        username,
    )
    _ensure_vehicle_units_for_line(session, header, line, username)
    result = line_to_dict(line, _pi_colour_hex_map(session))
    result["allocations"] = [allocation_to_dict(row) for row in repo.list_allocations_by_line(session, line.pi_line_id)]
    return result


def update_pi_line(session: Session, pi_line_code: str, payload: dict[str, Any], username: str) -> dict:
    line = repo.get_line_by_code(session, pi_line_code)
    if not line:
        raise HTTPException(status_code=404, detail="PI line not found")
    header = repo.get_header_by_code(session, line.pi_code)
    if not header:
        raise HTTPException(status_code=404, detail="PI not found")
    material_code = _clean(payload.get("materialCode")) if "materialCode" in payload else line.material_code
    material_changed = "materialCode" in payload and material_code != line.material_code
    if material_changed:
        pricing_date = _resolve_header_pricing_date(session, header, material_code)
        payload = _line_payload_from_material(
            session, header.country_code, material_code, payload, pricing_date=pricing_date,
        )
    else:
        payload = dict(payload)
    for attr, key in {
        "material_code": "materialCode",
        "bom": "bom",
        "brand": "brand",
        "model_name": "modelName",
        "version": "version",
        "powertrain": "powertrain",
        "exterior_color_name": "exteriorColorName",
        "exterior_color_code": "exteriorColorCode",
        "interior_color_name": "interiorColorName",
        "interior_colour_code": "interiorColourCode",
        "remark": "remark",
    }.items():
        if key in payload:
            setattr(line, attr, _clean(payload.get(key)))
    quantity_changed = "quantity" in payload
    if quantity_changed:
        line.quantity = _non_negative_int(payload["quantity"], "quantity")
    if "fobEur" in payload:
        line.fob_eur = _decimal_or_none(payload.get("fobEur"))
    line.amount_eur = _amount(line.quantity, line.fob_eur)
    line.updated_by = username
    line.row_version += 1
    session.flush()
    if quantity_changed:
        _sync_default_line_allocation(session, header, line, username)
        _ensure_vehicle_units_for_line(session, header, line, username)
    _sync_vehicles_from_line(session, line, username)
    result = line_to_dict(line, _pi_colour_hex_map(session))
    result["allocations"] = [allocation_to_dict(row) for row in repo.list_allocations_by_line(session, line.pi_line_id)]
    return result


def _historical_backfill_review(
    session: Session,
    default_country: str,
    line_items: list[dict[str, Any]],
) -> tuple[set[str], bool]:
    historical_codes: set[str] = set()
    surcharge_review_required = False
    for item in line_items:
        if not isinstance(item, dict):
            continue
        material_code = _clean(item.get("materialCode"))
        if not material_code:
            continue
        sku = og_repo.get_current_baseline_sku_by_code(session, material_code)
        if sku and og_repo.resolve_effective_lifecycle_status(sku, date.today()) == "historical":
            historical_codes.add(material_code)
            tier = og_repo.resolve_effective_colour_tier(sku)
            resolved = og_repo.resolve_colour_surcharge_for_sku(session, sku, tier)
            current_amount = resolved.get("amount")
            for allocation in _line_item_allocations(item, default_country):
                fob = og_repo.get_fob_for_country_sku(
                    session,
                    str(allocation["countryCode"]),
                    material_code,
                )
                saved_amount = (
                    float(fob.colour_surcharge_eur)
                    if fob and fob.colour_surcharge_eur is not None
                    else 0.0 if tier == "single"
                    else None
                )
                if (
                    current_amount is None
                    or saved_amount is None
                    or round(saved_amount, 2) != round(float(current_amount), 2)
                ):
                    surcharge_review_required = True
    return historical_codes, surcharge_review_required


def _validate_historical_backfill_request(
    session: Session,
    default_country: str,
    line_items: list[dict[str, Any]],
    year: int,
    month: int,
    requested_order_date: date | None,
    include_historical: bool,
    confirm_historical: bool,
    confirm_historical_surcharge: bool,
) -> set[str]:
    historical_codes, surcharge_review_required = _historical_backfill_review(session, default_country, line_items)
    if not historical_codes:
        return historical_codes
    if (year, month) > (date.today().year, date.today().month):
        raise HTTPException(
            status_code=400,
            detail="Historical materials cannot be used for a future month; extend the BOM template end date first.",
        )
    if not include_historical or not confirm_historical:
        raise HTTPException(
            status_code=400,
            detail=(
                "Historical material requires explicit confirmation. "
                "This will not reactivate the material."
            ),
        )
    if requested_order_date is None:
        raise HTTPException(
            status_code=400,
            detail="Historical PI backfill requires an orderDate inside the selected order month.",
        )
    if surcharge_review_required and not confirm_historical_surcharge:
        raise HTTPException(
            status_code=409,
            detail="Historical colour surcharge evidence differs or is missing; review and confirm the candidate price.",
        )
    return historical_codes


def generate_from_order_matrix(session: Session, payload: dict[str, Any], username: str,
                               allowed_brands: set[str] | None = None) -> dict:
    country = str(payload.get("countryCode") or "").upper()
    year = int(payload.get("orderYear") or 0)
    month = int(payload.get("orderMonth") or 0)
    if not country or year < 2000 or month < 1 or month > 12:
        raise HTTPException(status_code=400, detail="countryCode, orderYear, orderMonth are required")
    line_items = payload.get("lineItems")
    if line_items is None:
        plan = get_order_matrix_allocation_plan(session, country, year, month, allowed_brands=allowed_brands)
        line_items = plan["selectedLineItems"] if _truthy(payload.get("allowDuplicate")) else plan["remainingLineItems"]
    if not isinstance(line_items, list):
        raise HTTPException(status_code=400, detail="lineItems must be a list")
    if allowed_brands is not None:
        for item in line_items:
            sku = og_repo.get_sku_by_material_code_any_status(session, str(item.get("materialCode") or "")) if isinstance(item, dict) else None
            if not sku or str(sku.brand or "").strip().upper() not in allowed_brands:
                raise HTTPException(403, "PI contains unassigned brands; nothing created / PI 包含未授权品牌，未创建")
    if not _truthy(payload.get("allowDuplicate")):
        _validate_line_items_against_remaining(session, country, year, month, line_items)
    if not line_items:
        raise HTTPException(status_code=400, detail="No remaining positive order quantities found for this country/month")
    market_country_codes = _market_country_codes_for_line_items(
        payload.get("marketCountryCodes"),
        country,
        line_items,
    )
    requested_order_date = _parse_date(payload.get("orderDate"))
    include_historical = _truthy(payload.get("includeHistorical"))
    confirm_historical = _truthy(payload.get("confirmHistorical"))
    confirm_historical_surcharge = _truthy(payload.get("confirmHistoricalSurcharge"))
    confirm_undated_default = _truthy(payload.get("confirmUndatedDefaultFob"))
    historical_codes = _validate_historical_backfill_request(
        session,
        country,
        line_items,
        year,
        month,
        requested_order_date,
        include_historical,
        confirm_historical,
        confirm_historical_surcharge,
    )

    header = create_pi_header(session, {
        "countryCode": country,
        "countryName": payload.get("countryName"),
        "orderYear": year,
        "orderMonth": month,
        "officialPiNo": payload.get("officialPiNo"),
        "orderDate": payload.get("orderDate"),
        "orderingAccountCode": payload.get("orderingAccountCode"),
        "orderingAccountName": payload.get("orderingAccountName"),
        "marketCountryCodes": market_country_codes,
        "shipmentBatchCode": payload.get("shipmentBatchCode"),
        "portOfDischarge": payload.get("portOfDischarge"),
        "shipName": payload.get("shipName"),
        "etd": payload.get("etd"),
        "eta": payload.get("eta"),
        "readyForPickupDate": payload.get("readyForPickupDate"),
        "status": payload.get("status") or "draft",
        "remark": payload.get("remark"),
    }, username)
    header_model = repo.get_header_by_code(session, header["piCode"])
    if not header_model:
        raise HTTPException(status_code=500, detail="Failed to create PI")

    line_count = 0
    vehicle_count = 0
    for idx, item in enumerate(line_items, start=1):
        if not isinstance(item, dict):
            raise HTTPException(status_code=400, detail="lineItems must contain objects")
        allocations = _line_item_allocations(item, country)
        quantity = sum(int(allocation["quantity"]) for allocation in allocations)
        if quantity <= 0:
            continue
        material_code = _clean(item.get("materialCode"))
        if not material_code:
            raise HTTPException(status_code=400, detail="materialCode is required for PI line items")
        historical_backfill = material_code in historical_codes
        resolved_allocations: list[dict[str, Any]] = []
        for allocation in allocations:
            allocation_country = str(allocation["countryCode"]).upper()
            try:
                pricing_date = _resolve_pi_pricing_date(session, allocation_country, material_code, year, month,
                    requested_order_date, historical_backfill=historical_backfill)
                pricing_item = {**item, "historicalFobOverrideEur": allocation.get("historicalFobOverrideEur"),
                                "historicalPriceReason": allocation.get("historicalPriceReason")}
                resolved_payload = _line_payload_from_material(session, allocation_country, material_code, pricing_item,
                    pricing_date=pricing_date, historical_backfill=historical_backfill,
                    confirm_undated_default=confirm_undated_default)
            except HTTPException as exc:
                if exc.status_code != 409 or not isinstance(exc.detail, str):
                    raise
                raise HTTPException(409, {"code": "material_unavailable", "country": allocation_country,
                    "materialCode": material_code, "month": f"{year}-{month:02d}", "message": exc.detail,
                    "suggestion": "Review this material's country price/colour/date and choose an eligible order date. / 请定位核对该物料国家价格/颜色/日期，并选择有效下单日；已保留表单。"}) from exc
            resolved_allocations.append({
                **allocation,
                "fobEur": resolved_payload.get("fobEur"),
            })
        line_country = country if any(
            str(allocation["countryCode"]).upper() == country for allocation in resolved_allocations
        ) else str(resolved_allocations[0]["countryCode"]).upper()
        line_pricing_date = _resolve_pi_pricing_date(
            session,
            line_country,
            material_code,
            year,
            month,
            requested_order_date,
            historical_backfill=historical_backfill,
        )
        line_allocation = next(
            allocation
            for allocation in resolved_allocations
            if str(allocation["countryCode"]).upper() == line_country
        )
        line_item = {
            **item,
            "historicalFobOverrideEur": line_allocation.get("historicalFobOverrideEur"),
            "historicalPriceReason": line_allocation.get("historicalPriceReason"),
        }
        line_payload = _line_payload_from_material(
            session,
            line_country,
            material_code,
            line_item,
            pricing_date=line_pricing_date,
            historical_backfill=historical_backfill,
            confirm_undated_default=confirm_undated_default,
        )
        line_payload["quantity"] = quantity
        line = _build_line(session, header_model, idx, line_payload, username)
        repo.add_line(session, line)
        _add_line_allocations(session, header_model, line, resolved_allocations, username)
        line_count += 1
        _ensure_vehicle_units_for_line_allocations(session, header_model, line, resolved_allocations, username)
        vehicle_count += quantity

    return {"piCode": header_model.pi_code, "lineCount": line_count, "vehicleCount": vehicle_count}


def get_order_matrix_allocation_plan(session: Session, country: str, year: int, month: int,
                                     allowed_brands: set[str] | None = None) -> dict:
    country_code = country.upper()
    if not country_code or year < 2000 or month < 1 or month > 12:
        raise HTTPException(status_code=400, detail="country, year, month are required")

    order_month = f"{year}-{month:02d}"
    selected_items = _line_items_from_order_quantities(session, country_code, year, month)
    if allowed_brands is not None:
        skus = og_repo.get_skus_by_material_codes_any_status(session, [item["materialCode"] for item in selected_items])
        allowed_codes = {sku.material_code for sku in skus.values() if str(sku.brand or "").strip().upper() in allowed_brands}
        selected_items = [item for item in selected_items if item.get("materialCode") in allowed_codes]
    selected_by_material = {
        str(item["materialCode"]): item
        for item in selected_items
        if item.get("materialCode")
    }

    existing_allocations = repo.list_allocations_for_country_month(session, country_code, year, month)
    if allowed_brands is not None:
        saved_lines = {allocation.pi_line_id: repo.get_line_by_code(session, allocation.pi_line_code)
                       for allocation in existing_allocations}
        existing_allocations = [allocation for allocation in existing_allocations
                                if (saved_lines.get(allocation.pi_line_id) is not None
                                    and str(saved_lines[allocation.pi_line_id].brand or "").strip().upper() in allowed_brands)]
    existing_by_material: dict[str, int] = {}
    existing_vehicle_by_material: dict[str, int] = {}
    existing_line_rows: list[dict[str, Any]] = []
    for allocation in existing_allocations:
        material_code = allocation.material_code or ""
        if material_code:
            existing_by_material[material_code] = existing_by_material.get(material_code, 0) + int(allocation.quantity or 0)
            vehicle_count = repo.count_vehicles_for_line_country(session, allocation.pi_line_code, country_code)
            existing_vehicle_by_material[material_code] = existing_vehicle_by_material.get(material_code, 0) + vehicle_count
        existing_line_rows.append(allocation_to_dict(allocation))

    legacy_lines = repo.list_lines_without_allocations_for_country_month(session, country_code, order_month)
    if allowed_brands is not None:
        legacy_lines = [line for line in legacy_lines if str(line.brand or "").strip().upper() in allowed_brands]
    colour_hex_map = _pi_colour_hex_map(session) if legacy_lines else {}
    for line in legacy_lines:
        material_code = line.material_code or ""
        if material_code:
            existing_by_material[material_code] = existing_by_material.get(material_code, 0) + int(line.quantity or 0)
            vehicle_count = repo.count_vehicles_for_line(session, line.pi_line_code)
            existing_vehicle_by_material[material_code] = existing_vehicle_by_material.get(material_code, 0) + vehicle_count
        existing_line_rows.append(line_to_dict(line, colour_hex_map))

    line_rows: list[dict[str, Any]] = []
    remaining_items: list[dict[str, Any]] = []
    for item in selected_items:
        material_code = str(item.get("materialCode") or "")
        selected_quantity = int(item.get("quantity") or 0)
        generated_quantity = existing_by_material.get(material_code, 0)
        generated_vehicle_count = existing_vehicle_by_material.get(material_code, 0)
        remaining_quantity = max(selected_quantity - generated_quantity, 0)
        over_generated_quantity = max(generated_quantity - selected_quantity, 0)
        payload = _line_payload_from_material(session, country_code, material_code, item)
        row = {
            **payload,
            "selectedQuantity": selected_quantity,
            "generatedQuantity": generated_quantity,
            "generatedVehicleCount": generated_vehicle_count,
            "remainingQuantity": remaining_quantity,
            "overGeneratedQuantity": over_generated_quantity,
        }
        line_rows.append(row)
        if remaining_quantity > 0:
            remaining_items.append({
                **payload,
                "quantity": remaining_quantity,
            })

    for material_code, generated_quantity in sorted(existing_by_material.items()):
        if material_code in selected_by_material:
            continue
        payload = _line_payload_from_material(session, country_code, material_code, {"materialCode": material_code})
        line_rows.append({
            **payload,
            "selectedQuantity": 0,
            "generatedQuantity": generated_quantity,
            "generatedVehicleCount": existing_vehicle_by_material.get(material_code, 0),
            "remainingQuantity": 0,
            "overGeneratedQuantity": generated_quantity,
        })

    totals = {
        "selectedQuantity": sum(int(row["selectedQuantity"]) for row in line_rows),
        "generatedQuantity": sum(int(row["generatedQuantity"]) for row in line_rows),
        "generatedVehicleCount": sum(int(row["generatedVehicleCount"]) for row in line_rows),
        "remainingQuantity": sum(int(row["remainingQuantity"]) for row in line_rows),
        "overGeneratedQuantity": sum(int(row["overGeneratedQuantity"]) for row in line_rows),
    }
    return {
        "countryCode": country_code,
        "year": year,
        "month": month,
        "orderMonth": order_month,
        "lineItems": line_rows,
        "selectedLineItems": selected_items,
        "remainingLineItems": remaining_items,
        "existingLines": existing_line_rows,
        "totals": totals,
        "status": "complete" if totals["remainingQuantity"] == 0 else "pending",
    }


def list_pi_headers(session: Session, **filters) -> dict:
    rows, total = repo.list_headers(session, **filters)
    return {"items": [header_to_dict(row) for row in rows], "total": total}


def get_pi_detail(session: Session, pi_code: str, countries: set[str] | None = None,
                  brands: set[str] | None = None) -> dict:
    header = repo.get_header_by_code(session, pi_code)
    if not header:
        raise HTTPException(status_code=404, detail="PI not found")
    lines = repo.list_lines_by_pi(session, header.pi_id)
    if brands is not None:
        lines = [line for line in lines if str(line.brand or "").strip().upper() in brands]
    allocations = repo.list_allocations_by_pi(session, header.pi_id)
    allocations_by_line: dict[Any, list[PiOrderLineAllocation]] = {}
    for allocation in allocations:
        if countries is not None and allocation.market_country_code not in countries:
            continue
        allocations_by_line.setdefault(allocation.pi_line_id, []).append(allocation)
    vehicles = repo.list_vehicles_for_bulk_update(session, pi_code=pi_code)
    if countries is not None:
        vehicles = [vehicle for vehicle in vehicles if vehicle.country_code in countries]
    if brands is not None:
        vehicles = [vehicle for vehicle in vehicles if str(vehicle.brand or "").strip().upper() in brands]
    colour_hex_map = _pi_colour_hex_map(session)
    vehicle_rows = vehicles_to_dict(session, vehicles, colour_hex_map)
    line_rows: list[dict[str, Any]] = []
    for line in lines:
        row = line_to_dict(line, colour_hex_map)
        row["allocations"] = [allocation_to_dict(allocation) for allocation in allocations_by_line.get(line.pi_line_id, [])]
        if countries is not None:
            line_vehicles = [vehicle for vehicle in vehicle_rows if vehicle["piLineCode"] == line.pi_line_code]
            if not row["allocations"] and not line_vehicles:
                continue
            row["quantity"] = len(line_vehicles) if line_vehicles else sum(item["quantity"] for item in row["allocations"])
            prices = [(vehicle["fobEur"], 1) for vehicle in line_vehicles] if line_vehicles else [(item["fobEur"], item["quantity"]) for item in row["allocations"]]
            visible_prices = {price for price, _ in prices}
            row["fobEur"] = next(iter(visible_prices)) if len(visible_prices) == 1 else None
            row["amountEur"] = None if any(price is None for price, _ in prices) else sum(price * quantity for price, quantity in prices)
        line_rows.append(row)
    header_row = header_to_dict(header)
    if countries is not None or brands is not None:
        visible_markets = {vehicle["countryCode"] for vehicle in vehicle_rows}
        visible_markets.update(allocation["marketCountryCode"] for line in line_rows for allocation in line["allocations"])
        header_row["marketCountryCodes"] = [country for country in header_row["marketCountryCodes"] if country in visible_markets]
    return {
        "header": header_row,
        "lines": line_rows,
        "summary": repo.vehicle_summary(session, pi_code, countries, brands),
        "vehicles": vehicle_rows,
        "vehicleTotal": len(vehicles),
    }


def list_vehicle_units(session: Session, **filters) -> dict:
    rows, total = repo.list_vehicles(session, **filters)
    return {"items": vehicles_to_dict(session, rows), "total": total}


def get_vehicle_detail(session: Session, car_code: str) -> dict:
    vehicle = repo.get_vehicle_by_car_code(session, car_code)
    if not vehicle:
        raise HTTPException(status_code=404, detail="Vehicle not found")
    return vehicle_to_dict(session, vehicle)


def update_vehicle_unit(session: Session, car_code: str, payload: dict[str, Any], username: str) -> dict:
    vehicle = repo.get_vehicle_by_car_code(session, car_code)
    if not vehicle:
        raise HTTPException(status_code=404, detail="Vehicle not found")
    version = payload.get("rowVersion")
    if type(version) is not int or version < 1:
        raise HTTPException(400, "Vehicle version required; re-read PI / 缺少有效车辆版本，请重新读取 PI")
    session.refresh(vehicle, with_for_update=True)
    if version != vehicle.row_version:
        raise HTTPException(409, "Vehicle changed; nothing saved. Re-read PI / 车辆已变化，未保存，请重新读取 PI")
    _apply_vehicle_updates(session, vehicle, payload, username)
    session.flush()
    return vehicle_to_dict(session, vehicle)


def bulk_update_vehicle_units(session: Session, payload: dict[str, Any], username: str, *,
                              allowed_countries: set[str] | None = None,
                              allowed_brands: set[str] | None = None) -> dict:
    raw_codes = payload.get("carCodes", payload.get("car_codes"))
    if (not isinstance(raw_codes, list) or not raw_codes
            or any(not isinstance(code, str) or not code.strip() for code in raw_codes)):
        raise HTTPException(400, "Select vehicle rows / 请明确勾选车辆")
    car_codes = [code.strip().upper() for code in raw_codes]
    versions = payload.get("rowVersions")
    if (not isinstance(versions, dict) or not versions
            or any(type(version) is not int or version < 1 for version in versions.values())):
        raise HTTPException(400, "Vehicle versions required; re-read PI / 缺少有效车辆版本，请重新读取 PI")
    pi_code = _clean(payload.get("piCode") or payload.get("pi_code"))
    pi_line_code = _clean(payload.get("piLineCode") or payload.get("pi_line_code"))
    if pi_code:
        pi_code = pi_code.upper()
    if pi_line_code:
        pi_line_code = pi_line_code.upper()

    if pi_line_code:
        line = repo.get_line_by_code(session, pi_line_code)
        if not line:
            raise HTTPException(status_code=404, detail="PI line not found")
        if pi_code and line.pi_code != pi_code:
            raise HTTPException(status_code=400, detail="PI Line does not belong to PI")
        pi_code = line.pi_code
    if pi_code and not repo.get_header_by_code(session, pi_code):
        raise HTTPException(status_code=404, detail="PI not found")

    vehicles = repo.list_vehicles_for_bulk_update(
        session,
        pi_code=pi_code,
        pi_line_code=pi_line_code,
        lock=True,
        car_codes=car_codes,
    )
    code_set = set(car_codes)
    vehicles = [vehicle for vehicle in vehicles if vehicle.car_code in code_set]
    if (len(code_set) != len(car_codes) or set(versions) != code_set
            or {vehicle.car_code for vehicle in vehicles} != code_set
            or any(versions[vehicle.car_code] != vehicle.row_version for vehicle in vehicles)):
        raise HTTPException(409, "Selection changed; nothing saved. Re-read PI and select again / 勾选车辆已变化，未保存，请重新读取 PI 并重新勾选")

    if any((allowed_countries is not None and vehicle.country_code not in allowed_countries)
           or (allowed_brands is not None and str(vehicle.brand or "").upper() not in allowed_brands)
           for vehicle in vehicles):
        raise HTTPException(403, "Selected vehicles are outside your access / 勾选车辆超出授权范围，整批未保存")

    field_payload = _bulk_field_payload(payload.get("fields"))
    vin_list = _bulk_vin_list(payload.get("vinList") or payload.get("vins"))
    if not pi_code and (vin_list or not isinstance(payload.get("fields"), dict)
            or set(payload["fields"]) - {"logisticsNo", "physicalCountryCode", "customsStatus",
                                        "shipName", "logisticsStatus", "etd", "eta", "actualDepartureDate",
                                        "actualArrivalDate", "readyForPickupDate", "remark", "freightEur", "insuranceEur", "customValues"}):
        raise HTTPException(400, "Cross-PI edits support logistics and freight/insurance; use file preview for VIN/Engine ID / 跨PI仅物流及运保费；VIN和发动机序号请逐行预览")
    if not field_payload and not vin_list:
        raise HTTPException(status_code=400, detail="No VINs or bulk fields provided")

    empty_vin_vehicles = [vehicle for vehicle in vehicles if not _clean(vehicle.vin)]
    if len(vin_list) > len(empty_vin_vehicles):
        raise HTTPException(
            status_code=400,
            detail=(
                f"Pasted {len(vin_list)} VINs but only {len(empty_vin_vehicles)} vehicles "
                "in scope have empty VIN"
            ),
        )

    vin_by_car_code = {
        vehicle.car_code: vin
        for vehicle, vin in zip(empty_vin_vehicles, vin_list, strict=False)
    }
    updated_units = 0
    for vehicle in vehicles:
        vehicle_payload = dict(field_payload)
        assigned_vin = vin_by_car_code.get(vehicle.car_code)
        if assigned_vin:
            vehicle_payload["vin"] = assigned_vin
        if not vehicle_payload:
            continue
        _apply_vehicle_updates(session, vehicle, vehicle_payload, username)
        updated_units += 1
    session.flush()
    return {
        "piCode": pi_code,
        "piLineCode": pi_line_code,
        "matchedUnits": len(vehicles),
        "updatedUnits": updated_units,
        "vinAssigned": len(vin_list),
        "fieldsUpdated": sorted(field_payload.keys()),
    }


def search_vehicle_allocation(session: Session, keyword: str, *, vins: list[str] | None = None,
                              allowed_countries: set[str] | None = None, allowed_brands: set[str] | None = None,
                              page: int = 1, page_size: int = 8) -> dict:
    vins = [vin.strip().upper() for vin in vins] if vins is not None else None
    terms = re.findall(r"[^\s,;，；]+", keyword)
    if (len(keyword) > 20000 or len(vins or []) + len(terms) > 1000
            or any(not VIN_CODE_RE.fullmatch(vin) for vin in vins or [])):
        raise HTTPException(400, "Use at most 1,000 VINs or logistics numbers / 最多1000个VIN或物流号")
    flow = get_vehicle_status_flow_config(None, None)
    labels = {step["key"]: f'{step["key"]} {step["labelEn"]} {step.get("labelZh", "")}'
              for step in [*flow["allocation"], *flow["logistics"]]}
    result = repo.search_allocation_preview(session, keyword.strip(), vins=list(dict.fromkeys(vins)) if vins is not None else None,
        allowed_countries=allowed_countries, allowed_brands=allowed_brands, page=page, page_size=page_size, status_labels=labels)
    result["vehicles"] = vehicles_to_dict(session, result["vehicles"])
    return result


def plan_order_backfill(session: Session, rows: list[dict], country: str, order_date: date,
                        allowed_brands: set[str] | None, *, lock: bool = False) -> dict:
    """One confirmed order date per shipment. Never derive the order date from ETD/ETA."""
    if not rows or not re.fullmatch(r"[A-Z]{2}", country) or order_date > date.today():
        raise HTTPException(400, "Choose a market, actual order date and a non-empty shipment")
    by_material: dict[str, list[str]] = {}
    vins: set[str] = set()
    for row in rows:
        code = str(row.get("material_code") or row.get("bom") or "").strip().upper()
        vin = str(row.get("vin") or "").strip().upper()
        if (not code or not isinstance(row.get("vin"), str) or not VIN_CODE_RE.fullmatch(vin) or vin in vins
                or any(row.get(key) for key in ("car_code", "pi_code", "old_vin", "official_pi_no"))
                or str(row.get("country_code") or country).strip().upper() != country
                or (row.get("order_date") and _parse_date(row["order_date"]) != order_date)):
            raise HTTPException(400, f"Row {row.get('sheetRow') or row.get('sourceRow')}: check unique VIN, material, "
                                     "market and order date. For explicit PI/car targets use regular VIN import.")
        vins.add(vin)
        by_material.setdefault(code, []).append(vin)
    year, month = order_date.year, order_date.month
    cells = {code: og_repo.get_quantity_cell(session, country, year, month, code, for_update=lock)
             for code in sorted(by_material)}
    allocation = get_order_matrix_allocation_plan(session, country, year, month, allowed_brands)
    baseline = {line["materialCode"]: line for line in allocation["lineItems"]}
    occupied = {v.vin: v for v in repo.list_vehicles_by_vins(session, vins)}
    stmt = (select(PiVehicleUnit, PiOrderHeader.order_date)
            .join(PiOrderHeader, PiVehicleUnit.pi_id == PiOrderHeader.pi_id)
            .where(PiVehicleUnit.country_code == country, PiVehicleUnit.material_code.in_(list(by_material)),
                   PiOrderHeader.order_month == order_date.strftime("%Y-%m"),
                   PiOrderHeader.status.notin_(("closed", "cancelled")),
                   PiVehicleUnit.allocation_status != "cancelled",
                   (PiVehicleUnit.vin.is_(None) | PiVehicleUnit.vin.in_(vins)))
            .order_by(PiVehicleUnit.car_code))
    slots: dict[str, list[tuple[PiVehicleUnit, date | None]]] = {}
    matches = set()
    for vehicle, placed in session.execute(stmt.with_for_update() if lock else stmt):
        if allowed_brands is not None and (vehicle.brand or "").upper() not in allowed_brands:
            raise HTTPException(403, "Order contains an unassigned brand")
        if vehicle.vin and placed == order_date:
            matches.add(vehicle.vin)
        elif not vehicle.vin and placed in (None, order_date):
            slots.setdefault(vehicle.material_code, []).append((vehicle, placed))
    lines, targets = [], {}
    required: dict[str, list[str]] = {}
    for code, file_vins in by_material.items():
        sku = og_repo.get_current_baseline_sku_by_code(session, code)
        if not sku or (allowed_brands is not None and (sku.brand or "").upper() not in allowed_brands):
            raise HTTPException(403, f"{code}: unknown or unassigned material")
        if any(v in occupied and (v not in matches or occupied[v].material_code != code) for v in file_vins):
            raise HTTPException(409, f"{code}: VIN already assigned outside this order. Check market, date and PI.")
        pending = [v for v in file_vins if v not in occupied]
        available = slots.get(code, [])
        if pending and (len({v.pi_line_code for v, _ in available}) > 1 or any(
                not placed or v.logistics_no or v.engine_id or v.allocation_status != "unallocated"
                or v.ship_name or v.etd or v.eta for v, placed in available)):
            raise HTTPException(409, f"{code}: ambiguous or preassigned slots. Use regular VIN import with target PI.")
        for vin, (vehicle, _) in zip(pending, available):
            targets[vin] = [vehicle.car_code, vehicle.pi_code, vehicle.row_version]
        new_units = max(0, len(pending) - len(available))
        existing = baseline.get(code, {})
        selected = existing.get("selectedQuantity", 0)
        generated = existing.get("generatedQuantity", 0)
        price = None
        if new_units:
            if generated != existing.get("generatedVehicleCount", 0) or generated > selected:
                raise HTTPException(409, f"{code}: check the existing PI and selection totals first")
            historical, surcharge = _historical_backfill_review(
                session, country, [{"materialCode": code, "quantity": new_units}])
            pricing_date = _resolve_pi_pricing_date(session, country, code, year, month, order_date,
                                                    historical_backfill=bool(historical))
            quote = _line_payload_from_material(session, country, code, {}, pricing_date=pricing_date,
                                                historical_backfill=bool(historical), preview_only=True)
            if historical:
                required.setdefault("confirmHistorical", []).append(code)
            if surcharge:
                required.setdefault("confirmHistoricalSurcharge", []).append(code)
            if quote.get("undatedDefaultFob"):
                required.setdefault("confirmUndatedDefaultFob", []).append(code)
            price = quote.get("fobEur")
            if not price or price <= 0:
                raise HTTPException(409, f"{code}: no valid country price on the order date")
        lines.append({"materialCode": code, "skipped": len(file_vins) - len(pending),
                      "reuse": len(pending) - new_units, "newUnits": new_units,
                      "selected": selected, "generated": generated, "fobEur": float(price) if price else None,
                      "addQuantity": max(0, generated + new_units - selected) if new_units else 0,
                      "version": cells[code].row_version if cells[code] else 0})
    return {"country": country, "orderDate": order_date.isoformat(), "lines": lines,
            "targets": targets, "skipVins": sorted(occupied), "requiredConfirmations": required}


def apply_order_backfill(session: Session, rows: list[dict], plan: dict, username: str,
                         allowed_brands: set[str] | None, confirmations: dict | None = None) -> dict:
    country, placed = plan["country"], date.fromisoformat(plan["orderDate"])
    try:
        with session.begin_nested():
            if plan_order_backfill(session, rows, country, placed, allowed_brands, lock=True) != plan:
                raise HTTPException(409, "Order, price or VIN changed. Preview again.")
            required = plan["requiredConfirmations"]
            for key, materials in required.items():
                if not confirmations or confirmations.get(key) is not True:
                    raise HTTPException(409, f"Review and confirm {key}: {', '.join(materials)}")
            items = []
            for line in plan["lines"]:
                code = line["materialCode"]
                if line["addQuantity"]:
                    update_quantity_cell(session, country, placed.year, placed.month, code,
                                         line["selected"] + line["addQuantity"], username, line["version"],
                                         include_historical=code in required.get("confirmHistorical", []))
                if line["newUnits"]:
                    items.append({"materialCode": code, "quantity": line["newUnits"]})
            codes = sorted({slot[1] for slot in plan["targets"].values()})
            if items:
                # PI validation queries the monthly quantities with autoflush disabled.
                session.flush()
                generated = generate_from_order_matrix(session, {
                    "countryCode": country, "orderYear": placed.year, "orderMonth": placed.month,
                    "orderDate": placed.isoformat(), "lineItems": items, "remark": "Restored from VIN import",
                    "includeHistorical": "confirmHistorical" in required,
                    **{key: True for key in required},
                }, username, allowed_brands)
                codes.append(generated["piCode"])
                prices = {line["materialCode"]: line["fobEur"] for line in plan["lines"] if line["newUnits"]}
                header = repo.get_header_by_code(session, generated["piCode"])
                if {line.material_code: _float(line.fob_eur) for line in repo.list_lines_by_pi(session, header.pi_id)} != prices:
                    raise HTTPException(409, "Price changed. Preview again.")
            skipped = set(plan["skipVins"])
            pending = []
            for row in rows:
                vin = row["vin"].strip().upper()
                if vin not in skipped:
                    target = plan["targets"].get(vin)
                    pending.append({**row, "car_code": target[0] if target else None})
            if not pending:
                raise HTTPException(409, "All VINs already exist. Nothing to restore.")
            preview = preview_vehicle_import(session, pending, pi_codes=codes, allowed_countries={country},
                                             allowed_brands=allowed_brands)
            if preview["filledUnits"] != len(pending):
                raise HTTPException(409, "VIN targets changed or ambiguous. Review selected PIs.")
            result = apply_vehicle_import(session, pending, username, vin_preview=preview,
                                          allowed_countries={country}, allowed_brands=allowed_brands)
            return {**result, "piCodes": codes, "skippedUnits": len(skipped),
                    "createdUnits": sum(item["quantity"] for item in items)}
    except (ValueError, IntegrityError) as exc:
        raise HTTPException(409, str(exc) if isinstance(exc, ValueError) else "Order changed. Preview again.") from exc


def preview_vehicle_import(
    session: Session, rows: list[dict[str, Any]], *, pi_code: str | None = None,
    allow_replacing: bool = False, allowed_countries: set[str] | None = None, remove_vins: bool = False,
    allowed_brands: set[str] | None = None, pi_codes: list[str] | None = None,
) -> dict:
    if pi_code or pi_codes:
        return _preview_pi_vin_fill(session, rows, [pi_code] if pi_code else pi_codes, allow_replacing, allowed_countries, remove_vins, allowed_brands)
    warnings: list[str] = []
    errors: list[str] = []
    preview_rows: list[dict[str, Any]] = []
    new_headers: set[str] = set()
    new_lines: set[str] = set()
    new_units = 0
    updated_units = 0
    seen_vins: dict[str, int] = {}
    seen_cars: dict[str, int] = {}

    for row in rows:
        row_warnings, row_errors = _validate_import_row(row)
        vin = _clean(row.get("vin"))
        car_code = _clean(row.get("car_code"))
        if vin:
            if vin in seen_vins:
                row_errors.append(f"VIN duplicates row {seen_vins[vin]}")
            seen_vins[vin] = int(row.get("sourceRow") or 0)
        if car_code:
            car_upper = car_code.upper()
            if car_upper in seen_cars:
                row_errors.append(f"Car Code duplicates row {seen_cars[car_upper]}")
            seen_cars[car_upper] = int(row.get("sourceRow") or 0)

        vehicle = repo.get_vehicle_by_vin(session, vin) if vin else None
        if not vehicle and car_code:
            vehicle = repo.get_vehicle_by_car_code(session, car_code.upper())
        action = "update" if vehicle else "create"
        if action == "create":
            new_units += 1
            pi_code = _clean(row.get("pi_code"))
            if pi_code and not repo.get_header_by_code(session, pi_code.upper()):
                new_headers.add(pi_code.upper())
            line_code = _line_code_for_import_row(session, row)
            if line_code and not repo.get_line_by_code(session, line_code):
                new_lines.add(line_code)
        else:
            updated_units += 1
        logistics_no = _missing_logistics_no(row, vehicle, row_warnings)
        warnings.extend(f"Row {row.get('sourceRow')}: {msg}" for msg in row_warnings)
        errors.extend(f"Row {row.get('sourceRow')}: {msg}" for msg in row_errors)
        preview_rows.append({
            "sourceRow": row.get("sourceRow"),
            "action": action,
            "piCode": _clean(row.get("pi_code")),
            "carCode": car_code,
            "vin": vin,
            "logisticsNo": logistics_no,
            "materialCode": _clean(row.get("material_code")),
            "warnings": row_warnings,
            "errors": row_errors,
        })

    return {
        "totalRows": len(rows),
        "newHeaders": len(new_headers),
        "newLines": len(new_lines),
        "newUnits": new_units,
        "updatedUnits": updated_units,
        "warnings": warnings,
        "errors": errors,
        "previewRows": preview_rows[:200],
        "status": "error" if errors else "ok",
    }


def apply_vehicle_import(
    session: Session, rows: list[dict[str, Any]], username: str, *,
    vin_preview: dict | None = None, allowed_countries: set[str] | None = None,
    allowed_brands: set[str] | None = None,
) -> dict:
    if vin_preview is not None:
        return _apply_pi_vin_fill(session, vin_preview, username, allowed_countries, allowed_brands)
    preview = preview_vehicle_import(session, rows)
    if preview["errors"]:
        raise HTTPException(status_code=400, detail="Import has blocking errors")
    created = 0
    updated = 0
    for row in rows:
        vehicle = None
        vin = _clean(row.get("vin"))
        car_code = _clean(row.get("car_code"))
        if vin:
            vehicle = repo.get_vehicle_by_vin(session, vin)
        if not vehicle and car_code:
            vehicle = repo.get_vehicle_by_car_code(session, car_code.upper())
        if vehicle:
            header = repo.get_header_by_code(session, vehicle.pi_code)
            if header:
                _apply_header_import_updates(header, row, username)
            _apply_vehicle_updates(session, vehicle, _import_row_to_update_payload(row, vehicle), username)
            updated += 1
        else:
            _create_vehicle_from_import_row(session, row, username)
            created += 1
    return {"createdUnits": created, "updatedUnits": updated, "warnings": preview["warnings"]}


def _missing_logistics_no(row: dict, target: PiVehicleUnit | None, warnings: list[str]) -> str | None:
    number = _clean(row.get("logistics_no"))
    if number and target and target.logistics_no:
        if number.casefold() != target.logistics_no.casefold():
            warnings.append(f"Logistics No {number} differs; kept {target.logistics_no} / 物流号不符，保留原值")
        return None
    return number


def _vin_logistics_updates(row: dict, target: PiVehicleUnit, warnings: list[str]) -> dict[str, str]:
    """Only plan missing values. Never attach a different vessel's schedule."""
    ship, current = _clean(row.get("ship_name")), _clean(target.ship_name)
    if ship and current and ship.casefold() != current.casefold():
        warnings.append("Ship name differs from the vehicle; ship and dates skipped / 船名不符，已跳过船名和日期")
        return {}
    updates = {"shipName": ship} if ship and not current else {}
    if not (row.get("etd") or row.get("eta")):
        return updates
    etd, etd_error = _parse_import_date(row.get("etd"), "ETD")
    eta, eta_error = _parse_import_date(row.get("eta"), "ETA")
    if not etd or not eta:
        warnings.append((etd_error or eta_error or "ETD and ETA must be supplied together") + "; dates skipped / 日期未导入")
        return updates
    if (target.etd and target.etd != etd) or (target.eta and target.eta != eta):
        warnings.append("ETD or ETA differs from the vehicle; dates skipped / 计划日期与车辆不符，已跳过日期")
        return updates
    issues = _validate_dates(etd, eta, target.ready_for_pickup_date, errors=False)
    if issues:
        warnings.extend(f"{issue}; dates skipped / 日期未导入" for issue in issues)
        return updates
    if not target.etd:
        updates["etd"] = etd.isoformat()
    if not target.eta:
        updates["eta"] = eta.isoformat()
    return updates


def _preview_pi_vin_fill(
    session: Session, rows: list[dict[str, Any]], pi_codes: list[str],
    allow_replacing: bool, allowed_countries: set[str] | None, remove_vins: bool = False,
    allowed_brands: set[str] | None = None,
) -> dict:
    if not pi_codes or any(not repo.get_header_by_code(session, code) for code in pi_codes):
        raise HTTPException(404, "PI no longer exists. Select a PI again / PI 已不存在，请重新选择")
    vehicles = [v for code in dict.fromkeys(pi_codes) for v in repo.list_vehicles_for_bulk_update(session, pi_code=code)
                if (allowed_countries is None or v.country_code in allowed_countries)
                and (allowed_brands is None or str(v.brand or "").strip().upper() in allowed_brands)]
    by_car = {v.car_code: v for v in vehicles}
    by_material: dict[str, list[PiVehicleUnit]] = {}
    for vehicle in vehicles:
        by_material.setdefault((vehicle.material_code or "").upper(), []).append(vehicle)
    for row in rows:
        for key in ("vin", "old_vin", "car_code", "material_code", "bom"):
            row[key] = (_clean(row.get(key)) or "").upper()
    existing = {v.vin: v for v in repo.list_vehicles_by_vins(
        session, {r[key] for r in rows for key in ("vin", "old_vin") if r[key]},
    )}
    # Reserve explicit targets before assigning automatic slots, regardless of file order.
    reserved = {r["car_code"] for r in rows if r["car_code"]}
    reserved.update(existing[r["old_vin"]].car_code for r in rows if r["old_vin"] in existing)
    used: set[str] = set()
    seen_vins: set[str] = set()
    preview_rows: list[dict] = []
    errors: list[str] = []
    for row in rows:
        vin = row["vin"]
        material = row["material_code"] or row["bom"]
        issues: list[str] = []
        candidates = by_material.get(material, [])
        target = by_car.get(row["car_code"]) if row["car_code"] else existing.get(row["old_vin"])
        if target and target.car_code not in by_car:
            target = None
        occupied = existing.get(vin)
        if not VIN_CODE_RE.fullmatch(vin):
            issues.append("Invalid VIN: use 17 letters/digits / VIN 无效，请使用17位文本")
        if vin in seen_vins:
            issues.append("Duplicate VIN in file: remove duplicate row / 文件内 VIN 重复，请删除重复行")
        seen_vins.add(vin)
        if not candidates:
            issues.append("BOM is not in this PI or your country scope: check PI/BOM / 物料不在本 PI 或国家权限范围，请核对")
        if row["car_code"] and not target:
            issues.append("Target CarCode is outside this PI/country scope / 目标 CarCode 不属于本 PI 或国家权限范围")
        if row["old_vin"] and (not target or target.vin != row["old_vin"]):
            issues.append("Old VIN does not match the target: select CarCode / 旧 VIN 与目标不符，请指定 CarCode")
        if target and target not in candidates:
            issues.append("Target BOM differs: choose a same-BOM CarCode / 目标物料不符，请选择同物料 CarCode")
        if occupied:
            if occupied.car_code not in by_car or occupied not in candidates or (target and target != occupied):
                issues.append("VIN is assigned elsewhere: check PI/BOM/target / VIN 已被其他车辆占用，请核对 PI、物料和目标")
            else:
                target = occupied
        if remove_vins and target and target.vin and target.vin != vin:
            issues.append("Target VIN differs: preview the original file again / 目标 VIN 不符，请重新预览原文件")
        if not target and not issues and not remove_vins:
            empty = [v for v in candidates if not v.vin and v.car_code not in used | reserved]
            if len({(v.pi_line_code, v.country_code) for v in empty}) > 1:
                issues.append("Multiple lines/markets: select target CarCode / 存在多个明细或市场，请指定目标 CarCode")
            elif empty:
                target = empty[0]
            else:
                issues.append("No empty slot: verify quantity or select a replacement target / 无空位，请核对数量或指定替换目标")
        if target and target.car_code in used:
            issues.append("Target used by another file row: select another CarCode / 目标已分配给本文件其他行，请换目标")
        action = ("remove" if occupied and target and not issues else "skip") if remove_vins else (
            "skip" if occupied and not issues else "replace" if target and target.vin else "fill")
        engine_id = _clean(row.get("engine_id"))
        warnings: list[str] = []
        logistics_input = None
        logistics = {}
        number = None
        if not remove_vins and target and not issues and (action != "replace" or allow_replacing):
            number = _missing_logistics_no(row, target, warnings)
        if row.get("sourceSheet") and row.get("sheetRow") and not remove_vins:
            logistics_input = {key: row.get(key) for key in ("ship_name", "etd", "eta", "logisticsWarning")}
            if warning := _clean(row.get("logisticsWarning")):
                warnings.append(warning)
            if target and not issues and (action != "replace" or allow_replacing):
                logistics = _vin_logistics_updates(logistics_input, target, warnings)
        if not remove_vins and action == "skip" and target and (number or logistics or (engine_id and engine_id != target.engine_id)):
            action = "update"
        if action == "replace" and not allow_replacing:
            issues.append("Replacement is off: enable and confirm old → new VIN / 替换未开启，请勾选并确认旧→新 VIN")
        if issues:
            action = "conflict"
        elif target:
            used.add(target.car_code)
        errors.extend(f"Row {row.get('sourceRow')}: {issue}" for issue in issues)
        preview_rows.append({
            "sourceRow": row.get("sourceRow"), "action": action, "piCode": target.pi_code if target else None,
            "carCode": target.car_code if target else None, "vin": vin, "materialCode": material,
            "engineId": engine_id, "oldEngineId": target.engine_id if target else None,
            "logisticsNo": number, "inputLogisticsNo": _clean(row.get("logistics_no")),
            "oldVin": target.vin if target else None, "rowVersion": target.row_version if target else None,
            "requestedCarCode": row["car_code"] or None, "inputOldVin": row["old_vin"] or None,
            "sourceSheet": row.get("sourceSheet"), "sheetRow": row.get("sheetRow"),
            "countryCode": target.country_code if target else None, "logisticsInput": logistics_input,
            "shipName": logistics.get("shipName"), "etd": logistics.get("etd"), "eta": logistics.get("eta"),
            "warnings": warnings, "errors": issues,
        })
    counts = {action: sum(r["action"] == action for r in preview_rows) for action in ("fill", "replace", "remove", "skip", "conflict", "update")}
    return {
        "mode": "pi_vin_fill", "piCode": pi_codes[0] if len(pi_codes) == 1 else None, "piCodes": pi_codes,
        "allowReplacing": allow_replacing, "removeVins": remove_vins,
        "totalRows": len(rows), "newHeaders": 0, "newLines": 0, "newUnits": 0,
        "updatedUnits": counts["fill"] + counts["replace"] + counts["remove"] + counts["update"],
        "engineUpdatedUnits": sum(r["action"] not in {"skip", "conflict", "remove"} and bool(r["engineId"]) and r["engineId"] != r["oldEngineId"] for r in preview_rows),
        "removedUnits": counts["remove"], "filledUnits": counts["fill"],
        "replacedUnits": counts["replace"], "skippedUnits": counts["skip"], "conflictUnits": counts["conflict"],
        "remainingUnits": sum(not v.vin for v in vehicles) - counts["fill"] + counts["remove"],
        "warnings": [], "errors": errors, "previewRows": preview_rows,
        "targetVehicles": [{"carCode": v.car_code, "materialCode": (v.material_code or "").upper(),
                            "vin": v.vin, "countryCode": v.country_code, "piLineCode": v.pi_line_code} for v in vehicles],
        "status": "error" if errors else "ok",
    }


def _apply_pi_vin_fill(session: Session, preview: dict, username: str, allowed_countries: set[str] | None,
                       allowed_brands: set[str] | None = None) -> dict:
    if preview.get("status") != "ok":
        raise HTTPException(400, "Fix all preview conflicts before applying / 请先解决全部预览冲突")
    pi_codes = preview["piCodes"]
    try:
        with session.begin_nested():
            codes = [r["carCode"] for r in preview["previewRows"] if r["carCode"]]
            vehicles = repo.list_vehicles_for_bulk_update(session, car_codes=codes, lock=True) if codes else []
            by_car = {v.car_code: v for v in vehicles}
            rows = preview["previewRows"]
            existing = {v.vin: v for v in repo.list_vehicles_by_vins(session, {r["vin"] for r in rows})}
            for row in rows:
                if row["action"] == "skip" and not row["carCode"]:
                    if existing.get(row["vin"]):
                        raise HTTPException(409, "VIN changed: preview again / VIN 已变化，请重新预览")
                    continue
                vehicle = by_car.get(row["carCode"])
                if (not vehicle or vehicle.pi_code not in pi_codes or (allowed_countries is not None and vehicle.country_code not in allowed_countries)
                        or (allowed_brands is not None and str(vehicle.brand or "").strip().upper() not in allowed_brands)
                        or (vehicle.material_code or "").upper() != row["materialCode"]
                        or vehicle.vin != row["oldVin"] or vehicle.row_version != row["rowVersion"]):
                    raise HTTPException(409, "Target changed: preview again; nothing applied / 目标已变化，请重新预览，未写入任何车辆")
                owner = existing.get(row["vin"])
                if owner and owner.car_code != vehicle.car_code:
                    raise HTTPException(409, "VIN was assigned after preview: preview again / VIN 已被占用，请重新预览")
            for row in rows:
                if row["action"] != "skip":
                    fields = {"vin": None if row["action"] == "remove" else row["vin"]}
                    if row["action"] != "remove":
                        fields.update({key: row[key] for key in ("engineId", "logisticsNo", "shipName", "etd", "eta") if row.get(key)})
                    _apply_vehicle_updates(session, by_car[row["carCode"]], fields, username)
            session.flush()
    except IntegrityError as exc:
        raise HTTPException(409, "VIN changed concurrently: preview again; nothing applied / VIN 并发变化，请重新预览，未写入任何车辆") from exc
    return {"createdUnits": 0, "updatedUnits": preview["updatedUnits"],
            "removedUnits": preview.get("removedUnits", 0), "skippedUnits": preview["skippedUnits"], "warnings": []}


def export_vehicle_units(session: Session, *, columns: list[str] | None = None, car_codes: list[str] | None = None,
                         pivot: dict | None = None, **filters):
    result = list_vehicle_units(session, **filters)
    if result["total"] > len(result["items"]):
        raise HTTPException(400, "Export too large: narrow the view / 导出范围过大，请缩小筛选")
    vehicles = result["items"]
    if car_codes is not None:
        by_code = {vehicle["carCode"]: vehicle for vehicle in vehicles}
        if len(car_codes) != len(set(car_codes)) or any(code not in by_code for code in car_codes):
            raise HTTPException(409, "Export view changed. Re-read PI / 导出视图已变化，请重新读取 PI")
        vehicles = [by_code[code] for code in car_codes]
    if columns and "cocPdf" in columns:
        from app.services.coc_library_service import lookup_vins
        available = lookup_vins([vehicle["vin"] for vehicle in vehicles if vehicle["vin"]])
        for vehicle in vehicles:
            vehicle["cocPdf"] = "Awaiting VIN / 待录 VIN" if not vehicle["vin"] else "Available / 有 PDF" if vehicle["vin"] in available else "Missing / 缺 PDF"
    try:
        if pivot is not None:
            if not isinstance(pivot, dict):
                raise ValueError("Invalid pivot / 透视配置无效")
            return generate_vehicle_pivot_excel(vehicles, pivot)
        from sqlalchemy import select
        from app.db.models import VehicleCustomColumn
        custom = {f"custom:{c.column_id}": c.label for c in session.scalars(
            select(VehicleCustomColumn).where(VehicleCustomColumn.is_active.is_(True))).all()} if columns and any(key.startswith("custom:") for key in columns) else {}
        for vehicle in vehicles:
            vehicle.update({key: vehicle.get("customValues", {}).get(key[7:]) for key in custom})
        return generate_vehicle_allocation_excel(vehicles, columns, custom_labels=custom)
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


def header_to_dict(header: PiOrderHeader) -> dict:
    return {
        "piId": str(header.pi_id),
        "piCode": header.pi_code,
        "officialPiNo": header.official_pi_no,
        "countryCode": header.country_code,
        "countryName": header.country_name,
        "orderingAccountCode": header.ordering_account_code,
        "orderingAccountName": header.ordering_account_name,
        "marketCountryCodes": list(header.market_country_codes or [header.country_code]),
        "shipmentBatchCode": header.shipment_batch_code,
        "portOfDischarge": header.port_of_discharge,
        "orderDate": _date_str(header.order_date),
        "orderMonth": header.order_month,
        "piSequenceNo": header.pi_sequence_no,
        "shippingScheduleUrl": header.shipping_schedule_url,
        "feishuTrackingUrl": header.feishu_tracking_url,
        "shipName": header.ship_name,
        "etd": _date_str(header.etd),
        "eta": _date_str(header.eta),
        "actualDepartureDate": _date_str(header.actual_departure_date),
        "actualArrivalDate": _date_str(header.actual_arrival_date),
        "readyForPickupDate": _date_str(header.ready_for_pickup_date),
        "status": header.status,
        "remark": header.remark,
        "rowVersion": header.row_version,
        "createdAtUtc": header.created_at_utc.isoformat() if header.created_at_utc else None,
        "updatedAtUtc": header.updated_at_utc.isoformat() if header.updated_at_utc else None,
    }


def _pi_colour_hex_map(session: Session) -> dict[tuple[str, str], str | None]:
    """Read latest library HEX once per response, never alter order snapshots."""
    return {
        (rule["brand"], rule["colourCode"]): rule["standardColourHex"]
        if not rule["hasNameConflict"] and not rule["hasSwatchConflict"] else None
        for rule in og_repo.list_colour_hex_rules(session)
    }


def _pi_colour_hex(order: PiOrderLine | PiVehicleUnit, colours: dict[tuple[str, str], str | None]) -> str | None:
    return colours.get((og_repo.normalize_brand(order.brand), str(order.exterior_color_code or "").strip().upper()))


def line_to_dict(line: PiOrderLine, colour_hex_map: dict[tuple[str, str], str | None] | None = None) -> dict:
    return {
        "piLineId": str(line.pi_line_id),
        "piCode": line.pi_code,
        "piLineCode": line.pi_line_code,
        "lineSequenceNo": line.line_sequence_no,
        "materialCode": line.material_code,
        "bom": line.bom,
        "brand": line.brand,
        "modelName": line.model_name,
        "version": line.version,
        "powertrain": line.powertrain,
        "exteriorColorName": line.exterior_color_name,
        "exteriorColorCode": line.exterior_color_code,
        "colourHex": _pi_colour_hex(line, colour_hex_map or {}),
        "interiorColorName": line.interior_color_name,
        "interiorColourCode": line.interior_colour_code,
        "quantity": line.quantity,
        "fobEur": _float(line.fob_eur),
        "amountEur": _float(line.amount_eur),
        "remark": line.remark,
        "rowVersion": line.row_version,
    }


def allocation_to_dict(allocation: PiOrderLineAllocation) -> dict:
    return {
        "piLineAllocationId": str(allocation.pi_line_allocation_id),
        "piCode": allocation.pi_code,
        "piLineCode": allocation.pi_line_code,
        "marketCountryCode": allocation.market_country_code,
        "orderYear": allocation.order_year,
        "orderMonth": allocation.order_month,
        "materialCode": allocation.material_code,
        "quantity": allocation.quantity,
        "fobEur": _float(allocation.fob_eur),
    }


def vehicles_to_dict(session: Session, vehicles: list[PiVehicleUnit], colour_hex_map: dict[tuple[str, str], str | None] | None = None) -> list[dict]:
    header_cache: dict[str, PiOrderHeader | None] = {}
    price_cache: dict[tuple[str, str], float | None] = {}
    colours = colour_hex_map if colour_hex_map is not None else _pi_colour_hex_map(session)
    return [vehicle_to_dict(session, vehicle, header_cache, price_cache, colours) for vehicle in vehicles]


def vehicle_to_dict(
    session: Session,
    vehicle: PiVehicleUnit,
    header_cache: dict[str, PiOrderHeader | None] | None = None,
    price_cache: dict[tuple[str, str], float | None] | None = None,
    colour_hex_map: dict[tuple[str, str], str | None] | None = None,
) -> dict:
    cache = header_cache if header_cache is not None else {}
    if vehicle.pi_code not in cache:
        cache[vehicle.pi_code] = repo.get_header_by_code(session, vehicle.pi_code)
    header = cache.get(vehicle.pi_code)
    prices = price_cache if price_cache is not None else {}
    key = (vehicle.pi_line_code, vehicle.country_code)
    if key not in prices:
        line = repo.get_line_by_code(session, vehicle.pi_line_code)
        allocations = repo.list_allocations_by_line(session, line.pi_line_id) if line else []
        market = [a for a in allocations if a.market_country_code == vehicle.country_code]
        prices[key] = (_float(market[0].fob_eur) if len(market) == 1 else
                       _float(line.fob_eur) if line and not allocations and header and header.country_code == vehicle.country_code else None)
    return {
        "vehicleUnitId": str(vehicle.vehicle_unit_id),
        "piCode": vehicle.pi_code,
        "officialPiNo": header.official_pi_no if header else None,
        "orderingAccountCode": header.ordering_account_code if header else None,
        "orderingAccountName": header.ordering_account_name if header else None,
        "shipmentBatchCode": header.shipment_batch_code if header else None,
        "portOfDischarge": header.port_of_discharge if header else None,
        "piLineCode": vehicle.pi_line_code,
        "carCode": vehicle.car_code,
        "vin": vehicle.vin,
        "engineId": vehicle.engine_id,
        "logisticsNo": vehicle.logistics_no,
        "physicalCountryCode": vehicle.physical_country_code,
        "customsStatus": vehicle.customs_status,
        "customValues": dict(vehicle.custom_values or {}),
        "fobEur": prices[key],
        "freightEur": _float(vehicle.freight_eur),
        "insuranceEur": _float(vehicle.insurance_eur),
        "materialCode": vehicle.material_code,
        "bom": vehicle.bom,
        "brand": vehicle.brand,
        "modelName": vehicle.model_name,
        "version": vehicle.version,
        "powertrain": vehicle.powertrain,
        "exteriorColorName": vehicle.exterior_color_name,
        "exteriorColorCode": vehicle.exterior_color_code,
        "colourHex": _pi_colour_hex(vehicle, colour_hex_map if colour_hex_map is not None else _pi_colour_hex_map(session)),
        "interiorColorName": vehicle.interior_color_name,
        "interiorColourCode": vehicle.interior_colour_code,
        "orderDate": _date_str(header.order_date) if header else None,
        "orderMonth": header.order_month if header else None,
        "productionDate": _date_str(vehicle.production_date),
        "etd": _date_str(vehicle.etd),
        "eta": _date_str(vehicle.eta),
        "actualDepartureDate": _date_str(vehicle.actual_departure_date),
        "actualArrivalDate": _date_str(vehicle.actual_arrival_date),
        "readyForPickupDate": _date_str(vehicle.ready_for_pickup_date),
        "shipName": vehicle.ship_name,
        "countryCode": vehicle.country_code,
        "dealerCode": vehicle.dealer_code,
        "dealerName": vehicle.dealer_name,
        "customerRef": vehicle.customer_ref,
        "allocationStatus": vehicle.allocation_status,
        "logisticsStatus": vehicle.logistics_status,
        "shippingScheduleUrl": header.shipping_schedule_url if header else None,
        "feishuTrackingUrl": header.feishu_tracking_url if header else None,
        "remark": vehicle.remark,
        "rowVersion": vehicle.row_version,
    }


def _resolve_order_month(payload: dict[str, Any]) -> tuple[int, int, str]:
    raw_month = payload.get("orderMonth")
    if isinstance(raw_month, str) and re.fullmatch(r"\d{4}-\d{2}", raw_month):
        year = int(raw_month[:4])
        month = int(raw_month[5:7])
        return year, month, raw_month
    year = int(payload.get("orderYear") or datetime.utcnow().year)
    month = int(raw_month or datetime.utcnow().month)
    if month < 1 or month > 12:
        raise HTTPException(status_code=400, detail="orderMonth must be 1-12 or YYYY-MM")
    return year, month, f"{year}-{month:02d}"


def _apply_header_updates(header: PiOrderHeader, payload: dict[str, Any], username: str, allow_status: bool) -> None:
    fields = {
        "official_pi_no": "officialPiNo",
        "country_name": "countryName",
        "ordering_account_name": "orderingAccountName",
        "shipment_batch_code": "shipmentBatchCode",
        "port_of_discharge": "portOfDischarge",
        "shipping_schedule_url": "shippingScheduleUrl",
        "feishu_tracking_url": "feishuTrackingUrl",
        "ship_name": "shipName",
        "remark": "remark",
    }
    for attr, key in fields.items():
        if key in payload:
            setattr(header, attr, _clean(payload.get(key)))
    for attr, key in {
        "order_date": "orderDate",
        "etd": "etd",
        "eta": "eta",
        "actual_departure_date": "actualDepartureDate",
        "actual_arrival_date": "actualArrivalDate",
        "ready_for_pickup_date": "readyForPickupDate",
    }.items():
        if key in payload:
            setattr(header, attr, _parse_date(payload.get(key)))
    if allow_status and "status" in payload:
        header.status = _status(payload.get("status"), PI_STATUSES, header.status)
    if "marketCountryCodes" in payload:
        header.market_country_codes = _market_country_codes(payload.get("marketCountryCodes"), header.country_code)
    _validate_dates(header.etd, header.eta, header.ready_for_pickup_date, errors=True)
    header.updated_by = username


def _build_line(session: Session, header: PiOrderHeader, line_seq: int, payload: dict[str, Any], username: str) -> PiOrderLine:
    quantity = _non_negative_int(payload.get("quantity", 0), "quantity")
    fob = _decimal_or_none(payload.get("fobEur"))
    return PiOrderLine(
        pi_id=header.pi_id,
        pi_code=header.pi_code,
        pi_line_code=build_pi_line_code(header.pi_code, line_seq),
        line_sequence_no=line_seq,
        material_code=_clean(payload.get("materialCode")),
        bom=_clean(payload.get("bom")),
        brand=_clean(payload.get("brand")),
        model_name=_clean(payload.get("modelName")),
        version=_clean(payload.get("version")),
        powertrain=_clean(payload.get("powertrain")),
        exterior_color_name=_clean(payload.get("exteriorColorName")),
        exterior_color_code=_clean(payload.get("exteriorColorCode")),
        interior_color_name=_clean(payload.get("interiorColorName")),
        interior_colour_code=_clean(payload.get("interiorColourCode")),
        quantity=quantity,
        fob_eur=fob,
        amount_eur=_amount(quantity, fob),
        remark=_clean(payload.get("remark")),
        created_by=username,
        updated_by=username,
    )


def _build_vehicle_from_line(
    header: PiOrderHeader,
    line: PiOrderLine,
    unit_seq: int,
    username: str,
    country_code: str | None = None,
) -> PiVehicleUnit:
    year = int(header.order_month[:4])
    month = int(header.order_month[5:7])
    vehicle_country = (country_code or header.country_code).upper()
    return PiVehicleUnit(
        pi_id=header.pi_id,
        pi_line_id=line.pi_line_id,
        pi_code=header.pi_code,
        pi_line_code=line.pi_line_code,
        car_code=build_car_code(vehicle_country, year, month, header.pi_sequence_no, line.line_sequence_no, unit_seq),
        material_code=line.material_code,
        bom=line.bom,
        brand=line.brand,
        model_name=line.model_name,
        version=line.version,
        powertrain=line.powertrain,
        exterior_color_name=line.exterior_color_name,
        exterior_color_code=line.exterior_color_code,
        interior_color_name=line.interior_color_name,
        interior_colour_code=line.interior_colour_code,
        etd=header.etd,
        eta=header.eta,
        ready_for_pickup_date=header.ready_for_pickup_date,
        ship_name=header.ship_name,
        country_code=vehicle_country,
        created_by=username,
        updated_by=username,
    )


def _ensure_vehicle_units_for_line(session: Session, header: PiOrderHeader, line: PiOrderLine, username: str) -> None:
    existing_units = repo.count_vehicles_for_line(session, line.pi_line_code)
    if line.quantity < existing_units:
        raise HTTPException(
            status_code=409,
            detail="PI line quantity cannot be lower than existing vehicle units",
        )
    for unit_seq in range(existing_units + 1, line.quantity + 1):
        repo.add_vehicle(session, _build_vehicle_from_line(header, line, unit_seq, username))


def _ensure_vehicle_units_for_line_allocations(
    session: Session,
    header: PiOrderHeader,
    line: PiOrderLine,
    allocations: list[dict[str, Any]],
    username: str,
) -> None:
    existing_units = repo.count_vehicles_for_line(session, line.pi_line_code)
    if existing_units > 0:
        if line.quantity < existing_units:
            raise HTTPException(
                status_code=409,
                detail="PI line quantity cannot be lower than existing vehicle units",
            )
        return
    unit_seq = 1
    for allocation in allocations:
        country_code = str(allocation["countryCode"]).upper()
        quantity = int(allocation["quantity"] or 0)
        for _ in range(quantity):
            repo.add_vehicle(session, _build_vehicle_from_line(header, line, unit_seq, username, country_code))
            unit_seq += 1


def _sync_vehicles_from_line(session: Session, line: PiOrderLine, username: str) -> None:
    for vehicle in repo.list_vehicles_by_line(session, line.pi_line_code):
        vehicle.material_code = line.material_code
        vehicle.bom = line.bom
        vehicle.brand = line.brand
        vehicle.model_name = line.model_name
        vehicle.version = line.version
        vehicle.powertrain = line.powertrain
        vehicle.exterior_color_name = line.exterior_color_name
        vehicle.exterior_color_code = line.exterior_color_code
        vehicle.interior_color_name = line.interior_color_name
        vehicle.interior_colour_code = line.interior_colour_code
        vehicle.updated_by = username


def _line_items_from_order_quantities(session: Session, country: str, year: int, month: int) -> list[dict[str, Any]]:
    cells = og_repo.list_quantities_for_country_month(
        session,
        country_code=country,
        order_year=year,
        order_month=month,
        positive_only=True,
    )
    return [
        {
            "materialCode": cell.material_code,
            "quantity": cell.quantity,
            "fobEur": float(cell.fob_eur) if cell.fob_eur is not None else None,
        }
        for cell in cells
        if cell.quantity > 0
    ]


def _resolve_pi_pricing_date(
    session: Session,
    country: str,
    material_code: str,
    year: int,
    month: int,
    requested_order_date: date | None,
    historical_backfill: bool = False,
) -> date | None:
    if requested_order_date is not None:
        if requested_order_date.year != year or requested_order_date.month != month:
            raise HTTPException(status_code=400, detail="orderDate must be inside the selected order month")
    sku = (
        og_repo.get_current_baseline_sku_by_code(session, material_code)
        if historical_backfill
        else og_repo.get_sku_by_material_code_any_status(session, material_code)
    )
    if sku is None or not sku.bom_template:
        return requested_order_date
    month_start = date(year, month, 1)
    month_end = date(year, month, monthrange(year, month)[1])
    effective_from, effective_to = og_repo.get_lifecycle_dates(sku)
    if requested_order_date is None and not historical_backfill and (
        (effective_from is not None and effective_from > month_start)
        or (effective_to is not None and effective_to < month_end)
    ):
        raise HTTPException(status_code=409, detail="Template is available for only part of this month; choose an available orderDate / 模板仅部分日期可用，请选择有效下单日")
    periods = og_repo.list_country_template_fob_periods(session, country, sku.bom_template)
    if not periods:
        default_fob = og_repo.get_fob_for_country_sku(session, country, material_code)
        if default_fob is None or float(default_fob.final_fob_eur) <= 0:
            raise HTTPException(status_code=409, detail="No country FOB; save a positive country base in BOM Admin / 国家无有效价格，请先保存基准价")
        return requested_order_date or (month_start if effective_from is not None or effective_to is not None else None)
    availability = resolve_month_effective_fob(
        session, country, sku, year, month, default_fob=None, periods=periods,
        uses_periods=True, include_historical=historical_backfill,
        colour_pricing=og_repo.resolve_colour_surcharge_for_sku(session, sku, og_repo.resolve_effective_colour_tier(sku)),
    )
    if not availability["isEditable"]:
        raise HTTPException(status_code=409, detail=availability["reason"])
    if requested_order_date is not None:
        return requested_order_date
    if not availability["requiresOrderDate"]:
        return month_start
    raise HTTPException(
        status_code=409,
        detail=(
            f"{sku.bom_template} / {country} has date-specific availability or prices in "
            f"{year}-{month:02d}; choose an available orderDate before creating the PI / 请选择有效下单日"
        ),
    )


def _resolve_header_pricing_date(
    session: Session,
    header: PiOrderHeader,
    material_code: str | None,
) -> date | None:
    if not material_code:
        return header.order_date
    year, month, _ = _resolve_order_month({"orderMonth": header.order_month})
    return _resolve_pi_pricing_date(
        session,
        header.country_code,
        material_code,
        year,
        month,
        header.order_date,
    )


def _line_payload_from_material(
    session: Session,
    country: str,
    material_code: str | None,
    item: dict[str, Any],
    *,
    pricing_date: date | None = None,
    historical_backfill: bool = False,
    confirm_undated_default: bool = False,
    preview_only: bool = False,
) -> dict:
    payload = dict(item)
    if not material_code:
        return payload
    sku = (
        og_repo.get_current_baseline_sku_by_code(session, material_code)
        if historical_backfill
        else og_repo.get_sku_by_material_code_any_status(session, material_code)
    )
    fob = og_repo.get_fob_for_country_sku(session, country, material_code)
    if sku:
        interior_name, interior_code = sku.interior_color_name, sku.interior_colour_code
        if not interior_name and sku.bom_template and getattr(sku, "baseline_version_id", None):
            interiors = {(s.interior_color_name, s.interior_colour_code) for s in
                         og_repo.list_bom_template_skus(session, sku.bom_template, sku.baseline_version_id)
                         if s.interior_color_name}
            if len(interiors) == 1:
                interior_name, interior_code = next(iter(interiors))
        payload.update({
            "materialCode": sku.material_code,
            "bom": sku.bom_template,
            "brand": sku.brand,
            "modelName": sku.model_name,
            "version": sku.version,
            "powertrain": sku.powertrain,
            "exteriorColorName": sku.exterior_color_name,
            "exteriorColorCode": sku.exterior_color_code,
            "interiorColorName": interior_name,
            "interiorColourCode": interior_code,
        })
    if sku and pricing_date and sku.bom_template:
        dated_fob, conflict, evidence = resolve_date_effective_fob(
            session,
            country,
            sku,
            pricing_date,
            allow_historical_backfill=historical_backfill,
        )
        if evidence is not None:
            if dated_fob is None:
                reason = conflict.get("reason") if conflict else evidence.get("status")
                raise HTTPException(status_code=409, detail=reason)
            payload["fobEur"] = dated_fob
            return _apply_historical_price_override(payload, item, historical_backfill)
    if fob:
        if historical_backfill and preview_only:
            payload["undatedDefaultFob"] = True
        elif historical_backfill and not confirm_undated_default:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"{material_code} only has an undated legacy FOB for {country}; "
                    "confirm use of this price or create a dated price period."
                ),
            )
        payload["fobEur"] = float(fob.final_fob_eur)
    elif historical_backfill:
        raise HTTPException(
            status_code=409,
            detail=f"No FOB is available for historical material {material_code} / {country}.",
        )
    return _apply_historical_price_override(payload, item, historical_backfill)


def _apply_historical_price_override(
    payload: dict[str, Any],
    item: dict[str, Any],
    historical_backfill: bool,
) -> dict[str, Any]:
    raw_override = item.get("historicalFobOverrideEur")
    if not historical_backfill or raw_override in (None, ""):
        return payload
    override = _decimal_or_none(raw_override)
    if override is None or override < 0:
        raise HTTPException(status_code=400, detail="Historical FOB override must be zero or greater")
    current = _decimal_or_none(payload.get("fobEur"))
    if current is not None and override == current:
        return payload
    reason = _clean(item.get("historicalPriceReason"))
    if not reason:
        raise HTTPException(status_code=400, detail="Historical FOB override requires a reason")
    payload["fobEur"] = float(override)
    note = f"Historical price override: {reason}"
    payload["remark"] = f"{payload.get('remark')} | {note}" if payload.get("remark") else note
    return payload


def _validate_line_items_against_remaining(
    session: Session,
    country: str,
    year: int,
    month: int,
    line_items: list[dict[str, Any]],
) -> None:
    requested_by_country_material: dict[tuple[str, str], int] = {}
    for item in line_items:
        if not isinstance(item, dict):
            raise HTTPException(status_code=400, detail="lineItems must contain objects")
        material_code = _clean(item.get("materialCode"))
        if not material_code:
            raise HTTPException(status_code=400, detail="materialCode is required for PI line items")
        for allocation in _line_item_allocations(item, country):
            quantity = int(allocation["quantity"] or 0)
            if quantity <= 0:
                continue
            allocation_country = str(allocation["countryCode"]).upper()
            key = (allocation_country, material_code)
            requested_by_country_material[key] = requested_by_country_material.get(key, 0) + quantity

    remaining_cache: dict[str, dict[str, int]] = {}
    # Serialize against quantity edits and another batch using the existing cells.
    for allocation_country, material_code in sorted(requested_by_country_material):
        og_repo.get_quantity_cell(session, allocation_country, year, month, material_code, for_update=True)
    for allocation_country, material_code in requested_by_country_material:
        if allocation_country not in remaining_cache:
            plan = get_order_matrix_allocation_plan(session, allocation_country, year, month)
            remaining_cache[allocation_country] = {
                str(item.get("materialCode")): int(item.get("quantity") or 0)
                for item in plan["remainingLineItems"]
                if item.get("materialCode")
            }

    for (allocation_country, material_code), requested_quantity in requested_by_country_material.items():
        remaining_quantity = remaining_cache.get(allocation_country, {}).get(material_code, 0)
        if requested_quantity > remaining_quantity:
            raise HTTPException(
                status_code=409,
                detail={"code": "quantity_conflict", "country": allocation_country,
                    "materialCode": material_code, "month": f"{year}-{month:02d}",
                    "message": f"{allocation_country} {material_code}: requested {requested_quantity}, remaining {remaining_quantity}. / 请求{requested_quantity}台，待入批仅{remaining_quantity}台。",
                    "suggestion": "Review the monthly total and saved PI batches; reduce this batch or save a new remainder. / 请定位核对月总量及已有PI，再减少本批数量或保存新的待入批余量。"},
            )


def _line_item_allocations(item: dict[str, Any], default_country: str) -> list[dict[str, Any]]:
    raw_allocations = item.get("allocations")
    source_rows = raw_allocations if isinstance(raw_allocations, list) else [
        {
            "countryCode": default_country,
            "quantity": item.get("quantity"),
            "fobEur": item.get("fobEur"),
        }
    ]
    by_country: dict[str, dict[str, Any]] = {}
    for raw in source_rows:
        if not isinstance(raw, dict):
            raise HTTPException(status_code=400, detail="allocations must contain objects")
        country_code = str(raw.get("countryCode") or raw.get("marketCountryCode") or default_country).upper()
        if not country_code:
            raise HTTPException(status_code=400, detail="allocation countryCode is required")
        quantity = _non_negative_int(raw.get("quantity"), "allocation quantity")
        if quantity <= 0:
            continue
        current = by_country.get(country_code)
        if current:
            current["quantity"] = int(current["quantity"]) + quantity
            for key in ("historicalFobOverrideEur", "historicalPriceReason"):
                if current.get(key) in (None, "") and raw.get(key) not in (None, ""):
                    current[key] = raw.get(key)
        else:
            by_country[country_code] = {
                "countryCode": country_code,
                "quantity": quantity,
                "fobEur": raw.get("fobEur", item.get("fobEur")),
                "historicalFobOverrideEur": raw.get(
                    "historicalFobOverrideEur",
                    item.get("historicalFobOverrideEur"),
                ),
                "historicalPriceReason": raw.get(
                    "historicalPriceReason",
                    item.get("historicalPriceReason"),
                ),
            }
    return list(by_country.values())


def _market_country_codes_for_line_items(
    raw_market_countries: Any,
    default_country: str,
    line_items: list[dict[str, Any]],
) -> list[str]:
    market_country_codes = _market_country_codes(raw_market_countries, default_country)
    seen = set(market_country_codes)
    for item in line_items:
        if not isinstance(item, dict):
            continue
        for allocation in _line_item_allocations(item, default_country):
            country_code = str(allocation["countryCode"]).upper()
            if country_code not in seen:
                market_country_codes.append(country_code)
                seen.add(country_code)
    return market_country_codes


def _add_line_allocations(
    session: Session,
    header: PiOrderHeader,
    line: PiOrderLine,
    allocations: list[dict[str, Any]],
    username: str,
) -> None:
    year = int(header.order_month[:4])
    month = int(header.order_month[5:7])
    for allocation in allocations:
        quantity = int(allocation["quantity"] or 0)
        if quantity <= 0:
            continue
        repo.add_line_allocation(
            session,
            PiOrderLineAllocation(
                pi_id=header.pi_id,
                pi_line_id=line.pi_line_id,
                pi_code=header.pi_code,
                pi_line_code=line.pi_line_code,
                market_country_code=str(allocation["countryCode"]).upper(),
                order_year=year,
                order_month=month,
                material_code=line.material_code,
                quantity=quantity,
                fob_eur=_decimal_or_none(allocation.get("fobEur")) if allocation.get("fobEur") is not None else line.fob_eur,
                created_by=username,
                updated_by=username,
            ),
        )


def _sync_default_line_allocation(session: Session, header: PiOrderHeader, line: PiOrderLine, username: str) -> None:
    allocations = repo.list_allocations_by_line(session, line.pi_line_id)
    if not allocations:
        _add_line_allocations(
            session,
            header,
            line,
            [{"countryCode": header.country_code, "quantity": line.quantity, "fobEur": line.fob_eur}],
            username,
        )
        return
    if len(allocations) == 1 and allocations[0].market_country_code == header.country_code:
        allocation = allocations[0]
        allocation.quantity = line.quantity
        allocation.material_code = line.material_code
        allocation.fob_eur = line.fob_eur
        allocation.updated_by = username


def _apply_vehicle_updates(session: Session, vehicle: PiVehicleUnit, payload: dict[str, Any], username: str) -> None:
    if "customValues" in payload:
        from app.db.models import VehicleCustomColumn
        from sqlalchemy import select
        values = payload["customValues"]
        if (not isinstance(values, dict) or not values or len(values) > 100
                or any(not isinstance(key, str) or (value is not None and
                       (not isinstance(value, str) or len(value) > 2000)) for key, value in values.items())):
            raise HTTPException(400, "Custom values must be text up to 2000 characters / 自定义内容限2000字文本")
        active = set(session.scalars(select(VehicleCustomColumn.column_id).where(
            VehicleCustomColumn.column_id.in_(values), VehicleCustomColumn.is_active.is_(True)).with_for_update()).all())
        if active != set(values):
            raise HTTPException(409, "Column changed or removed; reload columns / 列已变化或删除，请刷新列设置")
        vehicle.custom_values = {**(vehicle.custom_values or {}), **values}
    costs = {}
    for attr, key in (("freight_eur", "freightEur"), ("insurance_eur", "insuranceEur")):
        if key in payload:
            raw = payload[key]
            try:
                amount = None if raw in (None, "") else Decimal(str(raw))
                if amount is not None and (not amount.is_finite() or amount < 0 or amount >= 10**12 or amount != amount.quantize(Decimal("0.01"))):
                    raise InvalidOperation
            except (InvalidOperation, ValueError):
                raise HTTPException(400, "Use non-negative EUR amounts with up to 2 decimals / EUR金额须非负且最多两位小数") from None
            costs[attr] = amount
    vin = _clean(payload.get("vin")) if "vin" in payload else vehicle.vin
    if vin and vin != vehicle.vin:
        existing = repo.get_vehicle_by_vin(session, vin)
        if existing and existing.vehicle_unit_id != vehicle.vehicle_unit_id:
            raise HTTPException(status_code=409, detail=f"VIN already assigned: {vin}")
    country = _clean(payload.get("physicalCountryCode"))
    if country and not re.fullmatch("[a-zA-Z]{2}", country):
        raise HTTPException(400, "Use a two-letter physical country code / 所在国请填写两位国家代码")
    if "customsStatus" in payload:
        customs = _clean(payload["customsStatus"])
        if customs and customs not in {"ready", "cleared"}:
            raise HTTPException(400, "Invalid customs status / 清关状态无效")
        vehicle.customs_status = customs
    if "physicalCountryCode" in payload:
        vehicle.physical_country_code = country.upper() if country else None
    string_fields = {
        "vin": "vin",
        "engine_id": "engineId",
        "logistics_no": "logisticsNo",
        "dealer_code": "dealerCode",
        "dealer_name": "dealerName",
        "customer_ref": "customerRef",
        "ship_name": "shipName",
        "remark": "remark",
    }
    for attr, key in string_fields.items():
        if key in payload:
            setattr(vehicle, attr, _clean(payload.get(key)))
    for attr, key in {
        "production_date": "productionDate",
        "etd": "etd",
        "eta": "eta",
        "actual_departure_date": "actualDepartureDate",
        "actual_arrival_date": "actualArrivalDate",
        "ready_for_pickup_date": "readyForPickupDate",
    }.items():
        if key in payload:
            setattr(vehicle, attr, _parse_date(payload.get(key)))
    if "allocationStatus" in payload:
        vehicle.allocation_status = _status(payload.get("allocationStatus"), ALLOCATION_STATUSES, vehicle.allocation_status)
    if "logisticsStatus" in payload:
        vehicle.logistics_status = _status(payload.get("logisticsStatus"), LOGISTICS_STATUSES, vehicle.logistics_status)
    _validate_dates(vehicle.etd, vehicle.eta, vehicle.ready_for_pickup_date, errors=True)
    vehicle.updated_by = username
    for attr, amount in costs.items():
        setattr(vehicle, attr, amount)
    if vehicle.vehicle_unit_id is None:
        vehicle.row_version = vehicle.row_version or 1
    else:
        vehicle.row_version = (vehicle.row_version or 1) + 1


def _bulk_field_payload(raw_fields: Any) -> dict[str, Any]:
    if not isinstance(raw_fields, dict):
        return {}
    allowed_fields = {
        "customValues",
        "productionDate",
        "etd",
        "eta",
        "actualDepartureDate",
        "actualArrivalDate",
        "readyForPickupDate",
        "logisticsNo",
        "physicalCountryCode",
        "customsStatus",
        "shipName",
        "dealerCode",
        "dealerName",
        "customerRef",
        "allocationStatus",
        "logisticsStatus",
        "remark",
        "freightEur",
        "insuranceEur",
    }
    return {key: raw_fields.get(key) for key in allowed_fields if key in raw_fields}


def _bulk_vin_list(raw_vins: Any) -> list[str]:
    if raw_vins is None:
        return []
    if isinstance(raw_vins, str):
        parts = re.split(r"[\s,;]+", raw_vins)
    elif isinstance(raw_vins, list):
        parts = [str(item) for item in raw_vins]
    else:
        raise HTTPException(status_code=400, detail="vinList must be a string or list")
    vins = [part.strip().upper() for part in parts if part and part.strip()]
    seen: set[str] = set()
    duplicates: list[str] = []
    for vin in vins:
        if vin in seen and vin not in duplicates:
            duplicates.append(vin)
        seen.add(vin)
    if duplicates:
        raise HTTPException(status_code=400, detail=f"Duplicate VINs in paste: {', '.join(duplicates[:5])}")
    return vins


def _validate_import_row(row: dict[str, Any]) -> tuple[list[str], list[str]]:
    warnings: list[str] = []
    errors: list[str] = []
    pi_code = _clean(row.get("pi_code"))
    car_code = _clean(row.get("car_code"))
    vin = _clean(row.get("vin"))
    country = _clean(row.get("country_code"))
    if not (pi_code or car_code or vin):
        errors.append("At least one of PI Code, Car Code, VIN is required")
    if pi_code and not parse_pi_code(pi_code.upper()):
        errors.append("PI Code format is invalid")
    if car_code and not parse_car_code(car_code.upper()):
        errors.append("Car Code format is invalid")
    if vin:
        normalized_vin = vin.upper()
        row["vin"] = normalized_vin
        if not VIN_CODE_RE.fullmatch(normalized_vin):
            errors.append("VIN format is invalid")
    if not country and pi_code:
        parsed = parse_pi_code(pi_code.upper())
        if parsed and len(str(parsed["countryCode"])) == 2:
            row["country_code"] = parsed["countryCode"]
    allocation = _clean(row.get("allocation_status"))
    logistics = _clean(row.get("logistics_status"))
    if allocation and allocation not in ALLOCATION_STATUSES:
        errors.append(f"Invalid allocation_status: {allocation}")
    if logistics and logistics not in LOGISTICS_STATUSES:
        errors.append(f"Invalid logistics_status: {logistics}")
    etd, etd_error = _parse_import_date(row.get("etd"), "ETD")
    eta, eta_error = _parse_import_date(row.get("eta"), "ETA")
    ready, ready_error = _parse_import_date(row.get("ready_for_pickup_date"), "Ready for Pickup Date")
    errors.extend([msg for msg in [etd_error, eta_error, ready_error] if msg])
    date_warnings = _validate_dates(etd, eta, ready, errors=False)
    warnings.extend(date_warnings)
    if eta and etd and eta < etd:
        errors.append("ETA should not be earlier than ETD")
    return warnings, errors


def _line_code_for_import_row(session: Session, row: dict[str, Any]) -> str | None:
    car_code = _clean(row.get("car_code"))
    pi_code = _clean(row.get("pi_code"))
    if car_code:
        parsed_car = parse_car_code(car_code.upper())
        if parsed_car and pi_code:
            return build_pi_line_code(pi_code.upper(), int(parsed_car["lineSequence"]))
    if not pi_code:
        return None
    header = repo.get_header_by_code(session, pi_code.upper())
    existing = repo.get_line_for_material(session, header.pi_id, _clean(row.get("material_code")), _clean(row.get("bom"))) if header else None
    if existing:
        return existing.pi_line_code
    next_seq = repo.next_line_sequence(session, header.pi_id) if header else 1
    return build_pi_line_code(pi_code.upper(), next_seq)


def _import_row_to_update_payload(row: dict[str, Any], vehicle: PiVehicleUnit | None = None) -> dict[str, Any]:
    number = _missing_logistics_no(row, vehicle, [])
    return {
        **({"logisticsNo": number} if number else {}),
        **({"engineId": _clean(row["engine_id"])} if _clean(row.get("engine_id")) else {}),
        "vin": _clean(row.get("vin")),
        "productionDate": row.get("production_date"),
        "etd": row.get("etd"),
        "eta": row.get("eta"),
        "actualDepartureDate": row.get("actual_departure_date"),
        "actualArrivalDate": row.get("actual_arrival_date"),
        "readyForPickupDate": row.get("ready_for_pickup_date"),
        "shipName": _clean(row.get("ship_name")),
        "dealerCode": _clean(row.get("dealer_code")),
        "dealerName": _clean(row.get("dealer_name")),
        "customerRef": _clean(row.get("customer_ref")),
        "allocationStatus": _clean(row.get("allocation_status")) or "unallocated",
        "logisticsStatus": _clean(row.get("logistics_status")) or "pending",
        "remark": _clean(row.get("remark")),
    }


def _create_vehicle_from_import_row(session: Session, row: dict[str, Any], username: str) -> PiVehicleUnit:
    pi_code = _clean(row.get("pi_code"))
    if not pi_code:
        raise HTTPException(status_code=400, detail=f"Row {row.get('sourceRow')}: PI Code is required for new vehicle")
    header = repo.get_header_by_code(session, pi_code.upper())
    parsed_pi = parse_pi_code(pi_code.upper())
    if not header:
        if not parsed_pi:
            raise HTTPException(status_code=400, detail=f"Row {row.get('sourceRow')}: invalid PI Code")
        import_country = _clean(row.get("country_code"))
        header_country = import_country.upper() if import_country else str(parsed_pi["countryCode"])
        header = PiOrderHeader(
            pi_code=pi_code.upper(),
            official_pi_no=_clean(row.get("official_pi_no")),
            country_code=header_country,
            country_name=_clean(row.get("country_name")),
            ordering_account_code=str(parsed_pi["scopeCode"]),
            ordering_account_name=_clean(row.get("country_name")),
            market_country_codes=[header_country],
            order_date=_parse_date(row.get("order_date")),
            order_month=str(parsed_pi["orderMonth"]),
            pi_sequence_no=int(parsed_pi["sequence"]),
            ship_name=_clean(row.get("ship_name")),
            shipping_schedule_url=_clean(row.get("shipping_schedule_url")),
            feishu_tracking_url=_clean(row.get("feishu_tracking_url")),
            etd=_parse_date(row.get("etd")),
            eta=_parse_date(row.get("eta")),
            ready_for_pickup_date=_parse_date(row.get("ready_for_pickup_date")),
            created_by=username,
            updated_by=username,
        )
        repo.add_header(session, header)

    _apply_header_import_updates(header, row, username)
    line = repo.get_line_for_material(session, header.pi_id, _clean(row.get("material_code")), _clean(row.get("bom")))
    if not line:
        car_code = _clean(row.get("car_code"))
        car_parts = parse_car_code(car_code.upper()) if car_code else None
        line_seq = int(car_parts["lineSequence"]) if car_parts else repo.next_line_sequence(session, header.pi_id)
        material_code = _clean(row.get("material_code"))
        pricing_date = _resolve_header_pricing_date(session, header, material_code)
        line_payload = _line_payload_from_material(session, header.country_code, material_code, {
            "materialCode": _clean(row.get("material_code")),
            "bom": _clean(row.get("bom")),
            "brand": _clean(row.get("brand")),
            "modelName": _clean(row.get("model_name")),
            "version": _clean(row.get("version")),
            "powertrain": _clean(row.get("powertrain")),
            "exteriorColorName": _clean(row.get("exterior_color_name")),
            "interiorColorName": _clean(row.get("interior_color_name")),
            "quantity": 0,
        }, pricing_date=pricing_date)
        line = _build_line(session, header, line_seq, line_payload, username)
        repo.add_line(session, line)

    car_code = _clean(row.get("car_code"))
    if not car_code:
        year = int(header.order_month[:4])
        month = int(header.order_month[5:7])
        car_code = build_car_code(header.country_code, year, month, header.pi_sequence_no, line.line_sequence_no, repo.next_unit_sequence(session, line.pi_line_code))
    vehicle = PiVehicleUnit(
        pi_id=header.pi_id,
        pi_line_id=line.pi_line_id,
        pi_code=header.pi_code,
        pi_line_code=line.pi_line_code,
        car_code=car_code.upper(),
        material_code=line.material_code or _clean(row.get("material_code")),
        bom=line.bom or _clean(row.get("bom")),
        brand=line.brand or _clean(row.get("brand")),
        model_name=line.model_name or _clean(row.get("model_name")),
        version=line.version or _clean(row.get("version")),
        powertrain=line.powertrain or _clean(row.get("powertrain")),
        exterior_color_name=line.exterior_color_name or _clean(row.get("exterior_color_name")),
        exterior_color_code=line.exterior_color_code,
        interior_color_name=line.interior_color_name or _clean(row.get("interior_color_name")),
        interior_colour_code=line.interior_colour_code,
        country_code=header.country_code,
        created_by=username,
        updated_by=username,
    )
    _apply_vehicle_updates(session, vehicle, _import_row_to_update_payload(row), username)
    repo.add_vehicle(session, vehicle)
    line.quantity += 1
    line.amount_eur = _amount(line.quantity, line.fob_eur)
    return vehicle


def _apply_header_import_updates(header: PiOrderHeader, row: dict[str, Any], username: str) -> None:
    payload = {
        "officialPiNo": row.get("official_pi_no"),
        "shipName": row.get("ship_name"),
        "shippingScheduleUrl": row.get("shipping_schedule_url"),
        "feishuTrackingUrl": row.get("feishu_tracking_url"),
        "orderDate": row.get("order_date"),
        "etd": row.get("etd"),
        "eta": row.get("eta"),
        "readyForPickupDate": row.get("ready_for_pickup_date"),
    }
    _apply_header_updates(header, {k: v for k, v in payload.items() if v not in (None, "")}, username, allow_status=False)


def _clean(value: object) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _account_code(value: object) -> str:
    text = _clean(value)
    if not text:
        raise HTTPException(status_code=400, detail="orderingAccountCode is required")
    normalized = re.sub(r"[^A-Z0-9]", "", text.upper())
    if not re.fullmatch(PI_SCOPE_CODE_RE, normalized):
        raise HTTPException(status_code=400, detail="orderingAccountCode must be 2-12 letters or numbers")
    return normalized


def _market_country_codes(value: object, fallback_country: str) -> list[str]:
    raw_values: list[object]
    if isinstance(value, list):
        raw_values = value
    elif isinstance(value, str):
        raw_values = re.split(r"[,/| ]+", value)
    else:
        raw_values = []
    result: list[str] = []
    for raw in [fallback_country, *raw_values]:
        text = _clean(raw)
        if not text:
            continue
        country_code = text.upper()
        if country_code not in result:
            result.append(country_code)
    return result


def _truthy(value: object) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "on"}
    return bool(value)


def _parse_date(value: object) -> date | None:
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, (int, float)):
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"Invalid date: {value}") from exc


def _parse_import_date(value: object, label: str) -> tuple[date | None, str | None]:
    try:
        return _parse_date(value), None
    except HTTPException:
        return None, f"{label} is invalid: {value}"


def _date_str(value: date | datetime | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    return value.isoformat()


def _status(value: object, allowed: set[str], default: str) -> str:
    text = _clean(value) or default
    if text not in allowed:
        raise HTTPException(status_code=400, detail=f"Invalid status: {text}")
    return text


def _non_negative_int(value: object, field: str) -> int:
    try:
        result = int(value or 0)
    except (TypeError, ValueError) as exc:
        raise HTTPException(status_code=400, detail=f"{field} must be a number") from exc
    if result < 0:
        raise HTTPException(status_code=400, detail=f"{field} must be non-negative")
    return result


def _decimal_or_none(value: object) -> Decimal | None:
    if value in (None, ""):
        return None
    return Decimal(str(value))


def _amount(quantity: int, fob: Decimal | float | None) -> Decimal | None:
    if fob is None:
        return None
    return Decimal(quantity) * Decimal(str(fob))


def _float(value: Decimal | float | None) -> float | None:
    return float(value) if value is not None else None


def _validate_dates(etd: date | None, eta: date | None, ready: date | None, errors: bool) -> list[str]:
    warnings: list[str] = []
    if eta and etd and eta < etd:
        if errors:
            raise HTTPException(status_code=400, detail="ETA should not be earlier than ETD")
        warnings.append("ETA is earlier than ETD")
    if ready and eta and ready < eta:
        warnings.append("Ready for Pickup Date is earlier than ETA")
    return warnings


# ── PI Deletion ──────────────────────────────────────────────────────────


def delete_pi(session: Session, pi_code: str) -> dict:
    """Hard-delete a PI and all its cascading children (lines, allocations, vehicles)."""
    header = repo.get_header_by_code(session, pi_code)
    if not header:
        raise ValueError("PI not found")
    deleted_code = header.pi_code
    repo.delete_header(session, pi_code)
    return {"pi_code": deleted_code, "deleted": True}


def delete_pi_line(session: Session, pi_line_code: str) -> dict:
    """Hard-delete a PI line and its cascading children (allocations, vehicles)."""
    line = repo.get_line_by_code(session, pi_line_code)
    if not line:
        raise ValueError("Line not found")
    deleted_code = line.pi_line_code
    repo.delete_line(session, pi_line_code)
    return {"pi_line_code": deleted_code, "deleted": True}
