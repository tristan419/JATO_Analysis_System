"""Swiss registrations have a different grain; never write to national JATO artifacts."""

import os
from collections.abc import Iterator, Sequence
from contextlib import closing
from datetime import datetime
from functools import reduce
from hashlib import sha256
from pathlib import Path
from typing import Annotated, BinaryIO, Literal
from uuid import uuid4
from xml.etree.ElementTree import ParseError
from zipfile import BadZipFile

from fastapi import HTTPException, UploadFile
from openpyxl import load_workbook
from openpyxl.utils.exceptions import InvalidFileException
from pydantic import BaseModel, ConfigDict, Field
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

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
# The preview service can only persist its own files in its systemd CacheDirectory.
CANDIDATE_ROOT = Path("/var/cache/jato-candidate/swiss_regions")
ROOT = (CANDIDATE_ROOT if os.getenv(monthly.RELEASE_ROLE_ENV, "").strip().lower() == "candidate"
        else monthly.MONTHLY_UPDATE_JOB_ROOT.parent / "swiss_regions")


def require_swiss_update() -> None:
    if ROOT == CANDIDATE_ROOT:
        if os.getenv("APP_RELEASE_SLOT") != "8001" or os.getenv(monthly.RELEASE_ROLE_ENV) != "candidate":
            raise HTTPException(423, "Swiss regional imports require an isolated Candidate slot.")
        return
    monthly.require_jato_monthly_enabled()


class MapPoint(BaseModel, extra="forbid"):
    lat: float = Field(ge=45.8, le=47.9)
    lon: float = Field(ge=5.9, le=10.5)


class MapEntry(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    id: str | None = Field(default=None, pattern=r"^[a-f0-9]{32}$")
    text: str = Field(min_length=1, max_length=500)


class MapPin(MapEntry, MapPoint):
    pass


LayerKey = Literal["rivals", "planned", "shade", "population", "charging", "retail"]
MapMonth = Annotated[str, Field(pattern=r"^(20[0-9]{2}-(0[1-9]|1[0-2]))?$")]
MapSelection = Annotated[list[Annotated[str, Field(max_length=256)]], Field(max_length=500)]


class MapView(MapEntry):
    lines: list[Annotated[list[MapPoint], Field(min_length=2, max_length=200)]] = Field(max_length=20)
    layers: dict[LayerKey, bool]
    analysis: LayerKey | None = None
    mode: Literal["dots", "cluster", "heat", "grid"]
    gridMetres: Literal[500, 1000, 5000, 20000]
    gridNumbers: bool
    selected: str = Field(pattern="^(" + "|".join(code for code in REGIONS.values() if code not in ("FL", "unknown")) + ")?$")
    matchedOnly: bool
    sharedOnly: bool
    term: str = Field(max_length=500)
    planSearch: str = Field(max_length=500)
    filters: dict[Annotated[str, Field(max_length=32)], MapSelection] = Field(max_length=9)
    vehicle: Literal["cars", "lcv", "bev", "deck", "all"]
    start: MapMonth
    period: MapMonth


MapNote = MapPin | MapView


def _notes_path(username: str) -> Path:
    return ROOT / "notes" / (sha256(username.encode()).hexdigest() + ".json")


def read_map_notes(username: str) -> list[dict]:
    path = _notes_path(username)
    return monthly._read_json(path)["notes"] if path.is_file() else []


def change_map_note(username: str, note_id: str | None, note: MapNote | None) -> list[dict]:
    require_swiss_update()
    path = _notes_path(username)
    with monthly._exclusive_file_lock(path.with_suffix(".lock")):
        notes = read_map_notes(username)
        if note_id is not None:
            previous = next((item for item in notes if item["id"] == note_id), None)
            if previous is None:
                raise HTTPException(404, "Note not found")
            notes.remove(previous)
        if note is not None:
            if len(notes) >= 500:
                raise HTTPException(409, "You can save up to 500 map notes. Delete an old note first.")
            notes.insert(0, {**note.model_dump(), "id": note_id or uuid4().hex})
        monthly._write_json(path, {"notes": notes})
        return notes


class PlannedDealer(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    name: str = Field(min_length=1, max_length=160)
    address: str = Field(min_length=1, max_length=240)
    lat: float = Field(ge=45.8, le=47.9)
    lon: float = Field(ge=5.9, le=10.5)
    plannedMonth: str = Field(pattern=r"^20[0-9]{2}-(0[1-9]|1[0-2])$")
    approximate: bool = False


def read_planned_dealers() -> list[dict]:
    path = ROOT / "planned-dealers.json"
    return monthly._read_json(path)["sites"] if path.is_file() else []


def update_planned_dealers(sites: list[PlannedDealer]) -> dict:
    def key(address: str) -> str:
        return " ".join(address.casefold().replace(",", " ").split())

    incoming = {key(site.address): site.model_dump() for site in sites}
    if not 1 <= len(sites) <= 500 or len(incoming) != len(sites) or "" in incoming:
        raise HTTPException(422, "Submit 1–500 unique planned addresses.")
    with monthly._exclusive_file_lock(ROOT / ".update.lock"):
        current = {key(site["address"]): site for site in read_planned_dealers()}
        added = len(incoming.keys() - current.keys())
        updated = sum(current[k] != incoming[k] for k in incoming.keys() & current.keys())
        if added or updated:
            current.update(incoming)
            monthly._write_json(ROOT / "planned-dealers.json", {"sites": list(current.values())})
        return {"added": added, "updated": updated, "total": len(current)}


Months = dict[str, dict[str, dict[str, int]]]
FILTERS = {
    "body_type": "Body type", "segment": "细分市场（按车长）", "origin": "车系",
    "make": "Make", "model": "Model", "version": "Version name",
    "registration": "Registration type", "powertrain": "动总规整",
    "vehicle_class": "车型类别",
}
DECK_CLASSES = ("CAR", "SUV", "MPV", "PICKUP")


def _aggregate(rows: Iterator[Sequence[object]], detail: Path | None = None) -> Months:
    columns = [str(value).strip() for value in next(rows, [])]
    labels = monthly._detect_month_columns(columns)
    dimensions = monthly.REGIONAL_REGISTRATION_COLUMNS
    if not labels or any(columns.count(name) != 1 for name in dimensions):
        raise HTTPException(422, "Data Export needs unique Countries, Region level 1, Vehicle/Volumes type and monthly columns.")
    country, region, vehicle = (columns.index(name) for name in dimensions)
    alias = monthly._find_country_column(columns)
    alias_index = columns.index(alias) if alias else None
    # Fuel type "electric" also includes plugins. Only count explicit BEV passenger rows.
    powertrain = next(
        (columns.index(name) for name in ("动总规整", "Powertrain type") if columns.count(name) == 1),
        None,
    )
    indexes = [(columns.index(label), datetime.strptime(label, "%Y %b").strftime("%Y-%m")) for label in labels]
    if len({key for _, key in indexes}) != len(indexes):
        raise HTTPException(422, "Duplicate monthly columns in Data Export.")
    last_column = max(country, region, vehicle, *(index for index, _ in indexes))
    months: Months = {}
    fields = {k: columns.index(v) for k, v in FILTERS.items() if columns.count(v) == 1}
    if powertrain is not None:
        fields["powertrain"] = powertrain
    # Keep one wide row, not one record per month; no source file or unrelated columns.
    values: dict[str, list] = {key: [] for key in ("region", "vehicle", *fields, *[k for _, k in indexes])}
    for line, row in enumerate(rows, 2):
        if all(value is None or value == "" for value in row):
            continue
        if len(row) <= last_column:
            raise HTTPException(422, f"Row {line}: missing required columns.")
        if str(row[country]).strip() != "Switzerland":
            raise HTTPException(422, f"Row {line}: only Switzerland is supported.")
        if alias_index is not None and alias_index < len(row) and str(row[alias_index] or "").strip().casefold() not in {"", "瑞士", "switzerland", "ch", "che"}:
            raise HTTPException(422, f"Row {line}: Countries and {alias} do not match.")
        code = REGIONS.get(str(row[region] if row[region] is not None else "").strip())
        kind = VEHICLES.get(str(row[vehicle]).strip())
        if not code or not kind:
            raise HTTPException(422, f"Row {line}: unknown region or vehicle type.")
        bev = (
            kind == "cars" and powertrain is not None and powertrain < len(row)
            and str(row[powertrain]).strip().upper() == "BEV"
        )
        category = fields.get("vehicle_class")
        deck = category is not None and category < len(row) and str(row[category]).strip().upper() in DECK_CLASSES
        if detail is not None:
            values["region"].append(code)
            values["vehicle"].append(kind)
            for field, index in fields.items():
                raw = row[index] if index < len(row) else None
                label = str(raw).strip() if raw is not None else ""
                values[field].append((label.upper() if field in ("powertrain", "vehicle_class") else label) or None)
        for index, key in indexes:
            value = row[index]
            if detail is not None:
                values[key].append(None if value == "" else value)
            if value is None or value == "":
                continue
            if type(value) not in (float, int) or value < 0 or not float(value).is_integer():
                raise HTTPException(422, f"Row {line}: registrations for {key} must be a non-negative integer.")
            month = months.setdefault(key, {})
            for group in (kind, "bev" if bev else None, "deck" if deck else None):
                if group:
                    counts = month.setdefault(group, {})
                    counts[code] = counts.get(code, 0) + int(value)
    if not months:
        raise HTTPException(422, "Data Export has no monthly registrations.")
    if detail is not None and fields:
        table = pa.table({k: pa.array(v, type=pa.int64() if k in months else pa.string())
                          for k, v in values.items() if k in months or k in fields or k in ("region", "vehicle")})
        pq.write_table(table, detail, compression="zstd")
    return months


def digest_swiss_regions(source: BinaryIO, detail: Path | None = None) -> Months:
    try:
        with closing(load_workbook(source, read_only=True, data_only=True, keep_links=False)) as workbook:
            sheet = workbook[monthly.DEFAULT_UPLOAD_SHEET_NAME]
            return _aggregate(sheet.iter_rows(values_only=True), detail)
    except (InvalidFileException, BadZipFile, KeyError, ValueError, OSError, ParseError) as exc:
        raise HTTPException(422, "Could not read the workbook. Check the Data Export sheet.") from exc


def _published() -> dict:
    path = ROOT / "registrations.json"
    return monthly._read_json(path) if path.exists() else {"months": {}}


def _vehicle_rows(table: pa.Table, vehicle: str) -> pa.Table | None:
    if vehicle == "all":
        return table
    mask = pc.equal(table["vehicle"], "lcv" if vehicle == "lcv" else "cars")
    if vehicle == "deck":
        if "vehicle_class" not in table.column_names:
            return None
        mask = pc.is_in(table["vehicle_class"], value_set=pa.array(DECK_CLASSES))
    if vehicle == "bev":
        if "powertrain" not in table.column_names:
            return None
        mask = pc.and_(mask, pc.equal(table["powertrain"], "BEV"))
    return table.filter(mask)


def _filtered_months(table: pa.Table, periods: list[str], group_by: str = "region") -> Months:
    result: Months = {p: {} for p in periods}
    for vehicle in ("cars", "lcv", "bev", "deck"):
        rows = _vehicle_rows(table, vehicle)
        if rows is None:
            continue
        sums = rows.group_by(group_by).aggregate([(p, "sum") for p in periods])
        for row in sums.to_pylist():
            label = row[group_by] or "Unclassified"
            for period in periods:
                count = row[period + "_sum"]
                if count is not None:
                    counts = result[period].setdefault(vehicle, {})
                    counts[label] = counts.get(label, 0) + count
    return result


# Aggregation level -> group -> (registrations, complete canton-months).
ShareTotals = dict[tuple[str, ...], dict[tuple, tuple[int, int]]]


def _add_share_totals(totals: ShareTotals, table: pa.Table, focus: pa.ChunkedArray,
                      periods: list[str], codes: set[str]) -> None:
    # Peers come from the full passenger-car market, not from the selected brand/model.
    scope = pc.and_(pc.equal(table["vehicle"], "cars"), pc.is_in(table["region"], value_set=pa.array(list(codes))))
    market = table.filter(scope)
    models = table.filter(pc.and_(scope, focus))

    def add(source: pa.Table, *keys: str) -> None:
        rows = source.group_by([*keys, "region"]).aggregate([(p, "sum") for p in periods])
        values = totals.setdefault(keys, {})
        for row in rows.to_pylist():
            key = tuple(row[k] for k in keys)
            units, count = values.get(key, (0, 0))
            for period in periods:
                amount = row[period + "_sum"]
                if amount is not None:
                    units += amount
                    count += 1
            values[key] = units, count

    # Aggregate each level directly: a model can span several powertrains and segments.
    add(market)
    add(market, "segment")
    add(market, "segment", "powertrain")
    add(models, "make", "model")
    add(models, "make", "model", "segment")
    add(models, "make", "model", "segment", "powertrain")


def _model_shares(groups: ShareTotals, expected: int) -> dict:
    def totals(*keys: str) -> dict[tuple, int | None]:
        return {key: units if count == expected else None for key, (units, count) in groups[keys].items()}

    segments = totals("segment")
    peers = totals("segment", "powertrain")
    by_model = {
        (make, model): {"make": make, "model": model, "units": units, "segments": []}
        for (make, model), units in totals("make", "model").items()
    }
    by_segment = {}
    for key, units in totals("make", "model", "segment").items():
        segment = key[2]
        entry = {"segment": segment, "units": units, "market": segments.get((segment,)) if segment else None,
                 "powertrains": []}
        by_segment[key] = entry
        by_model[key[:2]]["segments"].append(entry)
    for key, units in totals("make", "model", "segment", "powertrain").items():
        segment, engine = key[2:]
        by_segment[key[:3]]["powertrains"].append({
            "name": engine, "units": units, "market": peers.get((segment, engine)) if segment and engine else None,
        })
    return {"market": totals().get(()), "shares": list(by_model.values())}


def _regional_spikes(selected: dict[str, list[str]], period: str, group: str, vehicle: str) -> dict:
    end = monthly._normalize_month(period)
    dates = list(pd.period_range(end=end, periods=4, freq="M").astype(str))
    keys = ["segment"] if group == "segment" else ["make", "model", "version"]
    codes = set(REGIONS.values()) - {"FL", "unknown"}
    history: dict[tuple, dict[str, int]] = {}
    available: set[str] = set()
    for batch, periods in _published().get("sources", {}).items():
        months = sorted(set(dates).intersection(periods))
        if not months:
            continue
        path = ROOT / f"{batch}.parquet"
        columns = {"region", "vehicle", *keys, *selected, *months}
        if vehicle in ("deck", "bev"):
            columns.add("vehicle_class" if vehicle == "deck" else "powertrain")
        if not path.exists() or not columns.issubset(pq.read_schema(path).names):
            continue
        table = pq.read_table(path, columns=sorted(columns))
        for key, values in selected.items():
            column = pc.fill_null(table[key], "Unclassified") if key in ("powertrain", "segment") else table[key]
            table = table.filter(pc.is_in(column, value_set=pa.array(values)))
        rows = _vehicle_rows(table, vehicle)
        if rows is None:
            continue
        available.update(months)
        totals = rows.group_by(["region", *keys]).aggregate([(p, "sum") for p in months])
        for row in totals.to_pylist():
            if row["region"] not in codes or not all(row[k] for k in keys):
                continue
            key = (row["region"], *(row[k] for k in keys))
            history.setdefault(key, {}).update({p: row[p + "_sum"] for p in months if row[p + "_sum"] is not None})
    # A missing registration is not evidence of a zero baseline.
    groups: dict[tuple, list[dict]] = {}
    for (code, *labels), values in history.items():
        if len(values) != 4:
            continue
        now = values[end]
        avg = sum(values[p] for p in dates[:-1]) / 3
        if now - avg >= max(5, avg / 2):
            groups.setdefault(tuple(labels), []).append({"code": code, "now": now, "avg": avg})
    if len(available) < 4 or (history and not any(len(v) == 4 for v in history.values())):
        return {"spikes": None}
    ranked = []
    for labels, hits in groups.items():
        hits.sort(key=lambda h: (h["avg"] - h["now"], h["code"]))
        ranked.append({"label": " · ".join(labels), "cantons": hits})
    ranked.sort(key=lambda g: (-len(g["cantons"]), sum(h["avg"] - h["now"] for h in g["cantons"]), g["label"]))
    return {"spikes": ranked[:8]}


def read_swiss_regions(filters: dict[str, list[str]] | None = None, *, by_make: bool = False,
                       share_period: str | None = None, share_start: str | None = None,
                       share_canton: str | None = None, mix_canton: str | None = None,
                       mix_models: bool = False, spike_period: str | None = None,
                       spike_group: str = "segment", spike_vehicle: str = "cars") -> dict:
    selected = {k: v for k, v in (filters or {}).items() if v}
    if selected.keys() - FILTERS.keys():
        raise HTTPException(422, "Unsupported canton filter.")
    if spike_period is not None:
        if by_make or mix_canton or mix_models or share_period or share_start or share_canton:
            raise HTTPException(422, "Request regional spikes separately.")
        return _regional_spikes(selected, spike_period, spike_group, spike_vehicle)
    if mix_models and (not mix_canton or not any(len(selected.get(key, [])) == 1 for key in ("powertrain", "segment"))):
        raise HTTPException(422, "Choose a canton and a powertrain or segment for model details.")
    if mix_canton is not None:
        if mix_canton not in set(REGIONS.values()) - {"FL", "unknown"}:
            raise HTTPException(422, "Select a Swiss canton.")
        if by_make or share_period is not None or share_canton is not None:
            raise HTTPException(422, "Request the canton mix separately.")
        mix: dict[str, Months] = {"model": {}} if mix_models else {"powertrain": {}, "segment": {}}
    if by_make and not 1 <= len(selected.get("make", [])) <= 20:
        raise HTTPException(422, "Select 1–20 brands to compare.")
    if share_start is not None and share_period is None:
        raise HTTPException(422, "Select an end month for market share.")
    if share_period is not None:
        codes = set(REGIONS.values()) - {"FL", "unknown"}
        if by_make or not 1 <= len(selected.get("model", [])) <= 20:
            raise HTTPException(422, "Select 1–20 models for market share.")
        if share_canton is not None and share_canton not in codes:
            raise HTTPException(422, "Market share is available for the 26 Swiss cantons only.")
        if share_canton:
            codes = {share_canton}
        end = monthly._normalize_month(share_period)
        start = monthly._normalize_month(share_start) if share_start is not None else end
        if start > end:
            raise HTTPException(422, "The start month must not be later than the end month.")
        pending = set(pd.period_range(start, end, freq="M").astype(str))
        expected = len(pending) * len(codes)
        groups: ShareTotals = {}
    comparisons: dict[str, Months] = {}
    market: Months = {}
    data = _published()
    sources = data.pop("sources", {})
    options: dict[str, set[str]] = {}
    months: Months = {}
    for batch, periods in sources.items():
        if share_period is not None:
            periods = sorted(pending.intersection(periods))
            if not periods:
                continue
        path = ROOT / f"{batch}.parquet"
        if not path.exists():
            continue
        fields = set(pq.read_schema(path).names) & FILTERS.keys()
        if selected.keys() - fields:
            continue
        if by_make:
            fields &= selected.keys() | {"powertrain", "vehicle_class"}
        if share_period is not None:
            required = {"make", "model", "segment", "powertrain"} | selected.keys()
            if not required <= fields:
                continue
            fields = required
        if mix_canton is not None:
            fields &= selected.keys() | mix.keys() | {"powertrain", "vehicle_class"} | ({"make"} if mix_models else set())
            if mix_models and not {"model", "make"} <= fields:
                continue
            table = pq.read_table(path, columns=[*fields, "vehicle", *periods],
                                  filters=[("region", "=", mix_canton)])
            if mix_models:
                for key in ("segment", "powertrain"):
                    if "Unclassified" in selected.get(key, []):
                        table = table.set_column(table.column_names.index(key), key, pc.fill_null(table[key], "Unclassified"))
        else:
            table = pq.read_table(path, columns=[*fields, *(["region", "vehicle", *periods] if selected else [])])
        masks = {k: pc.is_in(table[k], value_set=pa.array(v)) for k, v in selected.items() if k in fields}
        if mix_canton is not None:
            subset = table.filter(reduce(pc.and_, masks.values())) if masks else table
            if mix_models:
                labels = pc.binary_join_element_wise(subset["make"], subset["model"], " · ",
                                                     null_handling="replace", null_replacement="Unknown")
                subset = subset.set_column(subset.column_names.index("model"), "model", labels)
            for dimension in mix.keys() & fields:
                mix[dimension].update(_filtered_months(subset, periods, dimension))
            continue
        if share_period is not None:
            _add_share_totals(groups, table, reduce(pc.and_, masks.values()), periods, codes)
            pending.difference_update(periods)
            if not pending:
                return _model_shares(groups, expected)
            continue
        if by_make:
            # Keep the segment and powertrain scope, not the selected brand's product range.
            scope = [mask for key, mask in masks.items() if key not in {"make", "model", "version"}]
            if scope:
                market.update(_filtered_months(table.filter(reduce(pc.and_, scope)), periods))
            else:
                market.update({p: data["months"][p] for p in periods if p in data["months"]})
            subset = table.filter(reduce(pc.and_, masks.values()))
            for make in subset["make"].unique().to_pylist():
                rows = subset.filter(pc.equal(subset["make"], make))
                comparisons.setdefault(make, {}).update(_filtered_months(rows, periods))
            continue
        for key in fields:
            column = table[key]
            others = [mask for other, mask in masks.items() if other != key]
            if others:
                column = column.filter(reduce(pc.and_, others))
            options.setdefault(key, set()).update(column.drop_null().unique().to_pylist())
        if selected:
            months.update(_filtered_months(table.filter(reduce(pc.and_, masks.values())), periods))
    if mix_canton is not None:
        return {"mix": mix}
    if share_period is not None:
        return {"shares": None}
    if by_make:
        return {"byMake": comparisons, "market": market}
    if options or selected:
        data["options"] = {k: sorted(v) for k, v in options.items()}
    if selected:
        data["unavailable"] = sorted(data["months"].keys() - months.keys())
        data["months"] = {p: months.get(p, {}) for p in data["months"]}
    return data


def preview_swiss_regions(file: UploadFile, username: str) -> dict:
    filename = monthly._validate_upload(file)
    if not filename.lower().endswith(".xlsx"):
        raise HTTPException(422, "Upload an .xlsx file with Swiss canton data.")
    monthly._normalize_size_bytes(file.size)
    with monthly._exclusive_file_lock(ROOT / ".update.lock", blocking=False) as acquired:
        if not acquired:
            raise HTTPException(409, "Another Swiss canton report is being processed. Try again later.")
        current = _published()
        preview_path = ROOT / "preview.json"
        previous = monthly._read_json(preview_path) if preview_path.exists() else {}
        batch = uuid4().hex
        detail = ROOT / f"{batch}.parquet"
        try:
            months = digest_swiss_regions(file.file, detail)
            preview = {"id": batch, "owner": username, "filename": filename, "months": months}
            monthly._write_json(preview_path, preview)
        except Exception:
            detail.unlink(missing_ok=True)
            raise
        if previous and previous["id"] not in current.get("sources", {}):
            (ROOT / f"{previous['id']}.parquet").unlink(missing_ok=True)
        return {
            "id": preview["id"], "filename": filename,
            "added": sorted(months.keys() - current["months"].keys()),
            "replaced": sorted(months.keys() & current["months"].keys()),
        }


def publish_swiss_regions(preview_id: str, username: str) -> dict:
    with monthly._exclusive_file_lock(ROOT / ".update.lock"):
        path = ROOT / "preview.json"
        preview = monthly._read_json(path) if path.exists() else {}
        if preview.get("id") != preview_id or preview.get("owner") != username:
            raise HTTPException(409, "The Swiss canton preview expired. Upload and review the file again.")
        data = _published()
        sources = data.setdefault("sources", {})
        for batch, periods in sources.items():
            sources[batch] = sorted(set(periods) - preview["months"].keys())
        expired = [batch for batch in sources if not sources[batch]]
        for batch in expired:
            del sources[batch]
        if (ROOT / f"{preview_id}.parquet").is_file():
            sources[preview_id] = sorted(preview["months"])
        data["months"].update(preview["months"])
        data["updatedAt"] = monthly._utc_now().isoformat()
        monthly._write_json(ROOT / "registrations.json", data)
        path.unlink()
        for batch in expired:
            (ROOT / f"{batch}.parquet").unlink(missing_ok=True)
        return read_swiss_regions()
