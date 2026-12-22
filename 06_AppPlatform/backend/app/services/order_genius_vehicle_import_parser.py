"""Excel parser for Order Genius PI vehicle allocation imports."""

from __future__ import annotations

import re
from collections.abc import Iterator
from datetime import date, datetime
from pathlib import Path
from typing import Any

import openpyxl


HEADER_MAP = {
    "pi code": "pi_code",
    "official pi no": "official_pi_no",
    "car code": "car_code",
    "vin": "vin",
    "logistics no": "logistics_no",
    "logistics no.": "logistics_no",
    "logistics number": "logistics_no",
    "物流号": "logistics_no",
    "物流单号": "logistics_no",
    "engine id": "engine_id",
    "engine number": "engine_id",
    "发动机序号": "engine_id",
    "发动机序列号": "engine_id",
    "old vin": "old_vin",
    "bom": "bom",
    "material code": "material_code",
    "物料号": "material_code",
    "brand": "brand",
    "model": "model_name",
    "model name": "model_name",
    "version": "version",
    "powertrain": "powertrain",
    "exterior colour": "exterior_color_name",
    "exterior color": "exterior_color_name",
    "interior colour": "interior_color_name",
    "interior color": "interior_color_name",
    "order date": "order_date",
    "order time": "order_month_hint",
    "order month": "order_month_hint",
    "production date": "production_date",
    "etd": "etd",
    "eta": "eta",
    "ship name": "ship_name",
    "country": "country_code",
    "country code": "country_code",
    "dealer code": "dealer_code",
    "dealer name": "dealer_name",
    "customer ref": "customer_ref",
    "allocation status": "allocation_status",
    "logistics status": "logistics_status",
    "ready for pickup date": "ready_for_pickup_date",
    "shipping schedule url": "shipping_schedule_url",
    "feishu tracking url": "feishu_tracking_url",
    "remark": "remark",
}

VIN_HEADER_LABELS = {"vin", "vin code", "vin no", "vin number", "车架号", "车辆识别码"}


def parse_vehicle_allocation_xlsx(file_path: Path, *, vin_fill: bool = False,
                                  unmatched_overview: list[str] | None = None) -> list[dict[str, Any]]:
    wb = openpyxl.load_workbook(file_path, data_only=True)
    try:
        ws = wb[wb.sheetnames[0]]
        header_row = _find_header_row(ws, vin_fill=vin_fill)
        if vin_fill and header_row is None and len(wb.worksheets) > 1 and (overview_header := _overview_header(ws)):
            return _logistics_rows(wb, overview_header, unmatched_overview)
        if header_row is None:
            raise ValueError("Use BOM / Material Code / 物料号 + VIN headers / 请提供完整物料号与 VIN 表头，不使用物料号组" if vin_fill else "Missing PI vehicle allocation headers")
        return list(_sheet_rows(ws, header_row))
    finally:
        wb.close()


def _sheet_rows(ws, header_row: int) -> Iterator[dict[str, Any]]:
    columns = _header_map(ws, header_row)
    for index in range(header_row + 1, ws.max_row + 1):
        row = {key: _normalise_cell(ws.cell(index, col).value) for key, col in columns.items()}
        if all(value is None for value in row.values()):
            continue
        row["sourceRow"] = index
        if ws.row_dimensions[index].hidden:
            row["sourceHidden"] = True
        yield row


def _overview_header(ws) -> int | None:
    if ws.title.strip().casefold() != "overview":
        return None
    return next((index for index in range(1, min(ws.max_row, 10) + 1)
                 if {"ship_name", "etd", "eta"} <= _header_map(ws, index).keys()), None)


def _ship_key(value: object) -> str:
    return "".join(str(value or "").casefold().split())


def _logistics_rows(wb, header_row: int, unmatched_overview: list[str] | None) -> list[dict[str, Any]]:
    voyages = [r for r in _sheet_rows(wb.worksheets[0], header_row) if r["ship_name"] and not r.get("sourceHidden")]
    matched = set()
    result: list[dict[str, Any]] = []
    for sheet in wb.worksheets[1:]:
        if sheet.sheet_state != "visible" or not (header := _find_header_row(sheet, vin_fill=True)):
            continue
        # Match only a complete vessel suffix: "NOVA" is not the ship "OVA".
        title = _ship_key(sheet.title)
        matches = [v for v in voyages if re.search(r"(?:^|[-_–—])" + re.escape(_ship_key(v["ship_name"])) + "$", title)]
        for row in _sheet_rows(sheet, header):
            if not (row.get("vin") or row.get("bom") or row.get("material_code")):
                continue
            row.update(sourceSheet=sheet.title, sheetRow=row["sourceRow"], sourceRow=len(result) + 1)
            _check_voyage(row, matches)
            if len(matches) == 1 and row.get("ship_name") and row.get("vin") and not row.get("sourceHidden"):
                matched.add(matches[0]["sourceRow"])
                if matches[0].get("order_month_hint"):
                    row["overview_order_month"] = matches[0]["order_month_hint"]
            result.append(row)
    if unmatched_overview is not None:
        unmatched_overview.extend(str(v["ship_name"]) for v in voyages if v["sourceRow"] not in matched)
    if not result:
        raise ValueError("No visible detail sheets with BOM / Material Code and VIN data")
    return result


def describe_voyages(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Show the source months side by side, never turn a month or sailing date into an order date."""
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        if row.get("sourceSheet"):
            grouped.setdefault(row["sourceSheet"], []).append(row)
    return [{
        "sheet": sheet,
        "rows": len(batch),
        "detailMonths": sorted({str(r["order_month_hint"]) for r in batch if r.get("order_month_hint")}),
        "overviewMonths": sorted({str(r["overview_order_month"]) for r in batch if r.get("overview_order_month")}),
        "scheduleIssues": sum(bool(r.get("logisticsWarning")) for r in batch),
    } for sheet, batch in grouped.items()]


def _check_voyage(row: dict[str, Any], matches: list[dict[str, Any]]) -> None:
    etd, eta = row.pop("etd", None), row.pop("eta", None)
    detail_ship = _ship_key(row.pop("ship_name", None))
    names = {_ship_key(m["ship_name"]) for m in matches}
    if len(names) == 1 and (not detail_ship or detail_ship in names):
        row["ship_name"] = matches[0]["ship_name"]
    dates = f"detail ETD {etd or '—'}, ETA {eta or '—'}"
    if not row.get("ship_name") or len(matches) != 1:
        row["logisticsWarning"] = f"No unique matching Overview voyage; {dates}"
        return
    plan = matches[0]
    dates += f"; Overview ETD {plan['etd'] or '—'}, ETA {plan['eta'] or '—'}"
    try:
        start, end = date.fromisoformat(str(etd)), date.fromisoformat(str(eta))
    except ValueError:
        reason = "Missing or invalid detail dates"
    else:
        if end < start:
            reason = "ETA precedes ETD"
        elif (start.isoformat(), end.isoformat()) != (plan["etd"], plan["eta"]):
            reason = "Dates do not match Overview"
        else:
            row.update(etd=start.isoformat(), eta=end.isoformat())
            return
    row["logisticsWarning"] = f"{reason}; {dates}"


def parse_vehicle_vin_list_xlsx(file_path: Path) -> list[str]:
    wb = openpyxl.load_workbook(file_path, data_only=True)
    try:
        vins: list[str] = []
        first = wb.worksheets[0]
        logistics = len(wb.worksheets) > 1 and _overview_header(first) and not _find_header_row(first, vin_fill=True)
        for ws in wb.worksheets:
            if logistics and (ws is first or ws.sheet_state != "visible"):
                continue
            vin_column = _find_vin_column(ws)
            if vin_column:
                for row_idx in range(vin_column["header_row"] + 1, ws.max_row + 1):
                    if ws.row_dimensions[row_idx].hidden:
                        continue
                    vins.extend(_cell_tokens(ws.cell(row=row_idx, column=vin_column["column"]).value))
                continue

            if logistics:
                continue
            for row_idx in range(1, ws.max_row + 1):
                if ws.row_dimensions[row_idx].hidden:
                    continue
                for col_idx in range(1, ws.max_column + 1):
                    vins.extend(_cell_tokens(ws.cell(row=row_idx, column=col_idx).value))
        return vins
    finally:
        wb.close()


def _find_header_row(ws, *, vin_fill: bool = False) -> int | None:
    for row_idx in range(1, min(ws.max_row, 10) + 1):
        values = {
            str(ws.cell(row=row_idx, column=col_idx).value or "").strip().lower()
            for col_idx in range(1, ws.max_column + 1)
        }
        if vin_fill and "vin" in values and any(HEADER_MAP.get(value) in {"bom", "material_code"} for value in values):
            return row_idx
        if not vin_fill and "pi code" in values and ("car code" in values or "vin" in values):
            return row_idx
    return None


def _find_vin_column(ws) -> dict[str, int] | None:
    for row_idx in range(1, min(ws.max_row, 10) + 1):
        for col_idx in range(1, ws.max_column + 1):
            raw = ws.cell(row=row_idx, column=col_idx).value
            label = str(raw or "").strip().lower()
            if label in VIN_HEADER_LABELS:
                return {"header_row": row_idx, "column": col_idx}
    return None


def _header_map(ws, row_idx: int) -> dict[str, int]:
    result: dict[str, int] = {}
    for col_idx in range(1, ws.max_column + 1):
        raw = ws.cell(row=row_idx, column=col_idx).value
        if raw is None:
            continue
        key = HEADER_MAP.get(str(raw).strip().lower())
        if key:
            result[key] = col_idx
    return result


def _cell_tokens(value: object) -> list[str]:
    normalised = _normalise_cell(value)
    if normalised in (None, ""):
        return []
    if not isinstance(normalised, str):
        normalised = str(normalised)
    tokens = [
        token.strip().upper()
        for token in normalised.replace(",", " ").replace(";", " ").split()
        if token.strip()
    ]
    return [
        token
        for token in tokens
        if token.lower() not in VIN_HEADER_LABELS
    ]


def _normalise_cell(value: object) -> Any:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str):
        text = value.strip()
        return text or None
    return value
