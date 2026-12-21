"""Swiss registrations have a different grain; never write to national JATO artifacts."""

from collections.abc import Iterator, Sequence
from contextlib import closing
from datetime import datetime
from typing import BinaryIO
from uuid import uuid4
from xml.etree.ElementTree import ParseError
from zipfile import BadZipFile

from fastapi import HTTPException, UploadFile
from openpyxl import load_workbook
from openpyxl.utils.exceptions import InvalidFileException

from app.services import jato_monthly_update_service as monthly


REGIONS = {
    "Zuerich": "ZH", "Berne": "BE", "Vaud": "VD", "Aargau": "AG", "Luzern": "LU",
    "St Gallen": "SG", "Ticino": "TI", "Geneve": "GE", "Thurgau": "TG", "Fribourg": "FR",
    "Valais": "VS", "Solothurn": "SO", "Basel-Landschaft": "BL", "Zug": "ZG", "Schwyz": "SZ",
    "Neuchatel": "NE", "Graubuenden": "GR", "Basel-Stadt": "BS", "Jura": "JU", "Schaffhausen": "SH",
    "Nidwalden": "NW", "Appenzell Innerrhoden": "AI", "Glarus": "GL",
    "Appenzell Ausserrhoden": "AR", "Obwalden": "OW", "Uri": "UR",
    "Furstentum Liechtenstein": "FL", "?": "unknown", "": "unknown",
}
VEHICLES = {"Cars registrations": "cars", "Light Commercial Vehicles registrations": "lcv"}
ROOT = monthly.MONTHLY_UPDATE_JOB_ROOT.parent / "swiss_regions"
Months = dict[str, dict[str, dict[str, int]]]


def _aggregate(rows: Iterator[Sequence[object]]) -> Months:
    columns = [str(value).strip() for value in next(rows, [])]
    labels = monthly._detect_month_columns(columns)
    dimensions = ("Countries", "Region level 1", "Vehicle/Volumes type")
    if not labels or any(columns.count(name) != 1 for name in dimensions):
        raise HTTPException(422, "Data Export 需要唯一的 Countries、Region level 1、Vehicle/Volumes type 和月度列。")
    country, region, vehicle = (columns.index(name) for name in dimensions)
    # Fuel type "electric" also includes plugins. Only count explicit BEV passenger rows.
    powertrain = next(
        (columns.index(name) for name in ("动总规整", "Powertrain type") if columns.count(name) == 1),
        None,
    )
    indexes = [(columns.index(label), datetime.strptime(label, "%Y %b").strftime("%Y-%m")) for label in labels]
    if len({key for _, key in indexes}) != len(indexes):
        raise HTTPException(422, "月度列重复，请检查 Data Export。")
    last_column = max(country, region, vehicle, *(index for index, _ in indexes))
    months: Months = {}
    for line, row in enumerate(rows, 2):
        if all(value is None or value == "" for value in row):
            continue
        if len(row) <= last_column:
            raise HTTPException(422, f"第 {line} 行缺少必需列。")
        if str(row[country]).strip() != "Switzerland":
            raise HTTPException(422, f"第 {line} 行不是瑞士数据，请仅上传 Switzerland。")
        code = REGIONS.get(str(row[region] if row[region] is not None else "").strip())
        kind = VEHICLES.get(str(row[vehicle]).strip())
        if not code or not kind:
            raise HTTPException(422, f"第 {line} 行地区或车辆类别无法识别。")
        bev = (
            kind == "cars" and powertrain is not None and powertrain < len(row)
            and str(row[powertrain]).strip().upper() == "BEV"
        )
        for index, key in indexes:
            value = row[index]
            if value is None or value == "":
                continue
            if type(value) not in (float, int) or value < 0 or not float(value).is_integer():
                raise HTTPException(422, f"第 {line} 行 {key} 上牌量不是非负整数。")
            month = months.setdefault(key, {})
            counts = month.setdefault(kind, {})
            counts[code] = counts.get(code, 0) + int(value)
            if bev:
                electric = month.setdefault("bev", {})
                electric[code] = electric.get(code, 0) + int(value)
    if not months:
        raise HTTPException(422, "Data Export 没有月度上牌数据。")
    return months


def digest_swiss_regions(source: BinaryIO) -> Months:
    try:
        with closing(load_workbook(source, read_only=True, data_only=True, keep_links=False)) as workbook:
            sheet = workbook[monthly.DEFAULT_UPLOAD_SHEET_NAME]
            return _aggregate(sheet.iter_rows(values_only=True))
    except (InvalidFileException, BadZipFile, KeyError, ValueError, OSError, ParseError) as exc:
        raise HTTPException(422, "无法读取 Excel，请检查 Data Export 工作表。") from exc


def read_swiss_regions() -> dict:
    path = ROOT / "registrations.json"
    return monthly._read_json(path) if path.exists() else {"months": {}}


def preview_swiss_regions(file: UploadFile, username: str) -> dict:
    filename = monthly._validate_upload(file)
    if not filename.lower().endswith(".xlsx"):
        raise HTTPException(422, "请上传 .xlsx 格式的瑞士分州数据。")
    monthly._normalize_size_bytes(file.size)
    with monthly._exclusive_file_lock(ROOT / ".update.lock", blocking=False) as acquired:
        if not acquired:
            raise HTTPException(409, "另一份瑞士州级数据正在处理，请稍后再试。")
        months = digest_swiss_regions(file.file)
        current = read_swiss_regions()["months"]
        preview = {"id": uuid4().hex, "owner": username, "filename": filename, "months": months}
        monthly._write_json(ROOT / "preview.json", preview)
        return {
            "id": preview["id"], "filename": filename,
            "added": sorted(months.keys() - current.keys()),
            "replaced": sorted(months.keys() & current.keys()),
        }


def publish_swiss_regions(preview_id: str, username: str) -> dict:
    with monthly._exclusive_file_lock(ROOT / ".update.lock"):
        path = ROOT / "preview.json"
        preview = monthly._read_json(path) if path.exists() else {}
        if preview.get("id") != preview_id or preview.get("owner") != username:
            raise HTTPException(409, "瑞士州级预览已失效，请重新上传并核对。")
        data = read_swiss_regions()
        data["months"].update(preview["months"])
        data["updatedAt"] = monthly._utc_now().isoformat()
        monthly._write_json(ROOT / "registrations.json", data)
        path.unlink()
        return data
