"""Material documents and model-shared photos; no BOM/price/order writes."""
from __future__ import annotations

import hashlib
import io
import json
import os
import re
from collections import Counter
from functools import lru_cache
from calendar import monthrange
from datetime import date, datetime, timezone
from pathlib import Path
from tempfile import SpooledTemporaryFile, TemporaryDirectory
from threading import BoundedSemaphore
from uuid import UUID
from zipfile import BadZipFile, ZIP_DEFLATED, ZipFile

from fastapi import HTTPException
from openpyxl import load_workbook
from openpyxl.utils import get_column_letter
from sqlalchemy import func, or_, select
from sqlalchemy.orm import Session

from app.core.security import ordering_brands, ordering_countries
from app.db.models import (ConfigVersion, MaterialAssetBinding, MaterialAssetFile,
                           MaterialAssetGroup, VehicleTrim)
from app.infra import engineering_config_repository as config_repo
from app.infra import order_genius_repository as bom_repo
from app.services.engineering_config_matrix_parser import parse_config_matrix, parse_countersign_matrix
from app.services.config_availability import classify_availability
from app.services.ordering_normalization import clean_text

MAX_FILE_BYTES = 100 * 1024 * 1024
MAX_CONFIG_BYTES = 32 * 1024 * 1024
MAX_STORED_PHOTO_BYTES = 6_000_000
MAX_GROUP_BYTES = 128 * 1024 * 1024
TRASH_MAX_BYTES = 2_000_000_000
ACTIVE_MAX_BYTES = int(os.getenv("APP_MATERIAL_ASSET_MAX_BYTES", "10000000000"))
MAX_DOWNLOAD_BYTES = 512 * 1024 * 1024
IMAGE_FORMATS = {"JPEG": "image/jpeg", "PNG": "image/png", "GIF": "image/gif", "WEBP": "image/webp", "BMP": "image/bmp", "TIFF": "image/tiff", "AVIF": "image/avif", "HEIF": "image/heif"}
_IMAGE_WORKERS = BoundedSemaphore(1)


def material_key(brand: str, model: str, template: str) -> str:
    return hashlib.sha256(json.dumps([brand, model, template], ensure_ascii=False).encode()).hexdigest()


def colour_key(code: str | None, name: str | None = None) -> str:
    """Use saved identifiers, never a HEX/name similarity match."""
    return "code:" + code.strip().upper() if clean_text(code) else "name:" + clean_text(name).upper()


def month_bounds(month: str) -> tuple[date, date]:
    try:
        if not re.fullmatch(r"\d{4}-\d{2}", month):
            raise ValueError
        first = date.fromisoformat(month + "-01")
        return first, first.replace(day=monthrange(first.year, first.month)[1])
    except ValueError as exc:
        raise HTTPException(422, "Choose a valid YYYY-MM / 请选择有效年月") from exc


def active_in_month(sku, first: date, last: date) -> bool:
    start, end = bom_repo.get_lifecycle_dates(sku)
    if start and end and start > end:
        return True  # Expose the conflicting row, but never offer its files.
    if start or end:
        return (start is None or start <= last) and (end is None or end >= first) and not (start and end and start > end)
    return bool(getattr(sku, "is_active", True)) and bom_repo.resolve_effective_lifecycle_status(sku, first) in {"active", "phase_out"}


def catalog_materials(session: Session, user, reference_month: str | None = None) -> dict[str, dict]:
    bounds = month_bounds(reference_month) if reference_month is not None else None
    countries = ordering_countries(session, user)
    if countries == set():
        return {}
    skus = bom_repo.list_all_material_skus_for_admin(
        session, country_code=countries, allowed_brands=ordering_brands(session, user), limit=None,
        country_month=bounds)
    materials: dict[str, dict] = {}
    for sku in skus:
        if bounds and not active_in_month(sku, *bounds):
            continue
        template = clean_text(sku.bom_template).upper()
        if "**" not in template:
            continue
        key = material_key(sku.brand, sku.model_name, template)
        first, last = bom_repo.get_lifecycle_dates(sku)
        item = materials.setdefault(key, {
            "key": key, "brand": sku.brand, "modelName": sku.model_name, "bomTemplate": template,
            "version": sku.version, "powertrain": sku.powertrain, "effectiveFrom": first.isoformat() if first else None,
            "effectiveTo": last.isoformat() if last else None, "historical": False,
            "colours": {}, "interiors": {}, "notes": [], "issues": [],
        })
        if first and last and first > last:
            item["issues"] = ["Invalid BOM lifecycle dates / BOM生效日期冲突"]
        if item["version"] != sku.version or item["effectiveFrom"] != (first.isoformat() if first else None) or item["effectiveTo"] != (last.isoformat() if last else None):
            item["issues"] = ["Conflicting BOM fields/dates / BOM字段或日期不一致"]
        item["historical"] = item["historical"] or bom_repo.resolve_effective_lifecycle_status(sku, date.today()) == "historical"
        code = clean_text(sku.exterior_color_code).upper()
        if code:
            previous = item["colours"].get(colour_key(code))
            if previous and (previous["hex"], previous["name"]) != (sku.colour_hex, sku.exterior_color_name):
                item["issues"] = ["Conflicting BOM colour fields / BOM色码字段不一致"]
            item["colours"][colour_key(code)] = {"key": colour_key(code), "code": code,
                "name": sku.exterior_color_name, "hex": sku.colour_hex}
        if clean_text(sku.interior_colour_code) or clean_text(sku.interior_color_name):
            inner = colour_key(sku.interior_colour_code, sku.interior_color_name)
            item["interiors"][inner] = {"key": inner, "code": sku.interior_colour_code,
                "name": sku.interior_color_name, "hex": None}
        if sku.remark and sku.remark not in item["notes"]:
            item["notes"].append(sku.remark)
    return materials


def archive_segment(value: str) -> str:
    """Human names, safe on Windows and never a ZIP traversal path."""
    value = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", value).strip(" .") or "_"
    suffix = Path(value).suffix
    if len(value) > 110 or len(value.encode("utf-8")) > 200:
        suffix = suffix if len(suffix) <= 12 else ""
        value = value[:100].encode("utf-8")[:180].decode("utf-8", "ignore").rstrip(" .") + suffix
    if value.split(".")[0].upper() in {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)), *(f"LPT{i}" for i in range(1, 10))}:
        value = "_" + value
    return value


def download_preview(session: Session, materials: dict, month: str) -> dict:
    month_bounds(month)
    catalog = read_catalog(session, materials, editor=False)
    versions = {v["id"]: v for v in catalog["versions"]}
    albums = {g["id"]: g for g in catalog["groups"]}
    bindings = {(b["materialKey"], b["kind"], b["colourKey"]): b for b in catalog["bindings"]}
    ids = {f["id"] for owner in [*versions.values(), *albums.values()] for f in owner["files"]}
    sizes = {str(id): size for id, size in session.execute(select(MaterialAssetFile.asset_file_id, func.octet_length(MaterialAssetFile.content)).where(MaterialAssetFile.asset_file_id.in_([UUID(id) for id in ids])))}
    rows, paths = [], set()
    for material in sorted(materials.values(), key=lambda m: (m["brand"], m["modelName"], m["version"], m["bomTemplate"])):
        root = "/".join(archive_segment(v) for v in (f'{material["brand"]} {material["modelName"]}', material["version"], material["bomTemplate"]))
        groups = []
        targets = [("config", "", "Configuration")]
        targets += [(kind, colour["key"], colour["code"] or colour["name"] or colour["key"]) for kind, colours in (("exterior", material["colours"]), ("interior", material["interiors"])) for colour in colours.values()]
        for kind, colour, label in targets:
            binding = bindings.get((material["key"], kind, colour))
            owner = (versions.get(binding["versionId"]) if kind == "config" else albums.get(binding["groupId"])) if binding else None
            folder = {"config": "Configuration", "exterior": "Exterior", "interior": "Interior"}[kind]
            folder = f"{root}/{folder}" + ("/" + archive_segment(label) if colour else "")
            files = []
            for file in (owner["files"] if owner and not material["issues"] else []):
                filename = archive_segment(file["filename"])
                path = f"{folder}/{filename}"
                suffix = 0
                while path.casefold() in paths:
                    suffix += 1
                    path = f"{folder}/{file['id']}_{suffix}_{filename}"
                paths.add(path.casefold())
                files.append({**file, "path": path, "bytes": sizes[file["id"]]})
            groups.append({"key": f'{material["key"]}:{kind}:{colour}', "kind": kind, "label": label, "colourKey": colour,
                           "bindingVersion": binding["rowVersion"] if binding else 0,
                           "sourceId": owner["id"] if owner else None, "files": files})
        rows.append({key: material[key] for key in ("key", "brand", "modelName", "version", "bomTemplate", "effectiveFrom", "effectiveTo", "issues")} | {"groups": groups})
    signature = hashlib.sha256(json.dumps([month, rows], sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    files = [f for row in rows for group in row["groups"] for f in group["files"]]
    return {"referenceMonth": month, "signature": signature, "materials": rows, "totalFiles": len(files), "totalBytes": sum(f["bytes"] for f in files), "maxBytes": MAX_DOWNLOAD_BYTES}


def selected_download(preview: dict, selected: list[str]) -> tuple[list[tuple[UUID, str]], str]:
    import csv
    from io import StringIO
    groups = {g["key"]: g for row in preview["materials"] for g in row["groups"]}
    if any(key not in groups or not groups[key]["files"] for key in selected):
        raise HTTPException(404, "Selection unavailable; reload preview / 选择已不可用，请重读预览")
    chosen = set(selected) if selected else set(groups)
    output = StringIO(newline="")
    writer = csv.writer(output)
    writer.writerow(["Month", "Brand", "Model", "Trim", "Material", "Effective from", "Effective to", "Kind", "Colour", "Source UUID", "File UUID", "Path", "Status"])
    entries = []
    for row in preview["materials"]:
        # Missing groups stay visible in an all-download index; explicit selection is exact.
        included = not selected or any(g["key"] in chosen for g in row["groups"])
        for group in row["groups"]:
            if group["key"] not in chosen and not (included and not group["files"]):
                continue
            for file in group["files"] or [None]:
                values = [preview["referenceMonth"], row["brand"], row["modelName"], row["version"], row["bomTemplate"], row["effectiveFrom"], row["effectiveTo"], group["kind"], group["label"], group["sourceId"], file["id"] if file else "", file["path"] if file else "", "ready" if file else ("; ".join(row["issues"]) or "not linked / no file")]
                writer.writerow(["'" + value if isinstance(value, str) and value.startswith(("=", "+", "-", "@", "\t", "\r")) else value for value in values])
                if file:
                    entries.append((UUID(file["id"]), file["path"]))
    if not entries:
        raise HTTPException(409, "No files in this month/selection / 本月或所选范围暂无可下载文件")
    return entries, output.getvalue()


def build_download_archive(session: Session, entries: list[tuple[UUID, str]], index: str | None = None, *, max_bytes: int = MAX_DOWNLOAD_BYTES):
    ids = {id for id, _ in entries}
    sizes = dict(session.execute(select(MaterialAssetFile.asset_file_id, func.octet_length(MaterialAssetFile.content)).where(MaterialAssetFile.asset_file_id.in_(ids), MaterialAssetFile.deleted_at_utc.is_(None))).all())
    if ids != sizes.keys():
        raise HTTPException(409, "Files changed; reload preview / 文件已变化，请重读预览")
    if sum(sizes[id] for id, _ in entries) > max_bytes:
        raise HTTPException(413, "Package too large; select fewer models/materials / 文件包过大，请按车型或物料分批勾选")
    output = SpooledTemporaryFile(max_size=8 * 1024 * 1024, mode="w+b")
    try:
        with ZipFile(output, "w", ZIP_DEFLATED) as archive:
            for id, path in entries:
                content = session.scalar(select(MaterialAssetFile.content).where(MaterialAssetFile.asset_file_id == id, MaterialAssetFile.deleted_at_utc.is_(None)))
                if content is None:
                    raise HTTPException(409, "Files changed; reload preview / 文件已变化，请重读预览")
                archive.writestr(path, content)
            if index is not None:
                archive.writestr("Materials.csv", b"\xef\xbb\xbf" + index.encode("utf-8"))
        output.seek(0)
        return output
    except BaseException:
        output.close()
        raise


def require_material(materials: dict, key: str) -> dict:
    material = materials.get(key)
    if material is None:
        raise HTTPException(404, "Material unavailable in this scope / 当前权限范围无此基准物料")
    return material


def binding_material(binding: MaterialAssetBinding) -> str:
    return material_key(binding.brand, binding.model_name, binding.bom_template)


def group_access(session: Session, group_id: UUID, materials: dict, *, editor: bool = False, lock: bool = False, include_deleted: bool = False) -> MaterialAssetGroup:
    stmt = select(MaterialAssetGroup).where(MaterialAssetGroup.asset_group_id == group_id)
    group = session.execute(stmt.with_for_update() if lock else stmt).scalar_one_or_none()
    if group is None or (group.deleted_at_utc and not include_deleted) or not any(m["brand"] == group.brand and m["modelName"] == group.model_name for m in materials.values()):
        raise HTTPException(404, "Photo group unavailable / 图片组不可用")
    if not editor:
        bindings = session.execute(select(MaterialAssetBinding).where(MaterialAssetBinding.asset_group_id == group_id)).scalars()
        if not any(binding_material(b) in materials for b in bindings):
            raise HTTPException(404, "Photo group unavailable / 图片组不可用")
    return group


def version_access(session: Session, version_id: UUID, materials: dict, *, lock: bool = False, include_deleted: bool = False) -> ConfigVersion:
    stmt = select(ConfigVersion).where(ConfigVersion.version_id == version_id)
    version = session.execute(stmt.with_for_update() if lock else stmt).scalar_one_or_none()
    if version is None or (version.deleted_at_utc and not include_deleted) or not version.values_snapshot_json:
        raise HTTPException(404, "Version snapshot unavailable / 无不可变配置版本")
    if not any(m["brand"] == version.brand and m["modelName"] == version.model_name and m["bomTemplate"] == version.material_no for m in materials.values()):
        links = session.scalars(select(MaterialAssetBinding).where(MaterialAssetBinding.config_version_id == version_id))
        if not any(binding_material(binding) in materials for binding in links):
            raise HTTPException(404, "Configuration unavailable / 配置不可用")
    return version


def file_metadata(file: MaterialAssetFile) -> dict:
    return {"id": str(file.asset_file_id), "filename": file.filename, "contentType": file.content_type, "sha256": file.sha256}


@lru_cache(maxsize=128)
def cover_hex(thumbnail: bytes) -> str | None:
    """Dominant colour of the middle 60% of a bounded cover thumbnail."""
    from PIL import Image
    try:
        with Image.open(io.BytesIO(thumbnail)) as image:
            w, h = image.size
            sample = image.convert("RGBA").resize((32, 32), box=(w*.2, h*.2, w*.8, h*.8))
            pixels = [(r, g, b) for r, g, b, a in sample.getdata() if a >= 128]
    except (OSError, ValueError):
        return None
    if not pixels:
        return None
    def bucket(rgb):
        return tuple(channel >> 5 for channel in rgb)
    dominant = Counter(map(bucket, pixels)).most_common(1)[0][0]
    values = [rgb for rgb in pixels if bucket(rgb) == dominant]
    return "#" + "".join(f"{round(sum(c) / len(c)):02X}" for c in zip(*values))


def read_catalog(session: Session, materials: dict, *, editor: bool) -> dict:
    bindings = [b for b in session.execute(select(MaterialAssetBinding)).scalars() if binding_material(b) in materials]
    linked = {b.asset_group_id for b in bindings if b.asset_group_id}
    linked_versions = {b.config_version_id for b in bindings if b.config_version_id}
    models = {(m["brand"], m["modelName"]) for m in materials.values()}
    groups = [g for g in session.execute(select(MaterialAssetGroup).where(MaterialAssetGroup.deleted_at_utc.is_(None))).scalars()
              if (g.brand, g.model_name) in models and (editor or g.asset_group_id in linked)]
    versions = [v for v in session.execute(select(ConfigVersion).where(ConfigVersion.values_snapshot_json.is_not(None), ConfigVersion.deleted_at_utc.is_(None))).scalars()
                if v.version_id in linked_versions or any(m["brand"] == v.brand and m["modelName"] == v.model_name and m["bomTemplate"] == v.material_no for m in materials.values())]
    group_ids, version_ids = {g.asset_group_id for g in groups}, {v.version_id for v in versions}
    file_sizes = session.execute(select(MaterialAssetFile, stored_bytes()).where(
        MaterialAssetFile.deleted_at_utc.is_(None),
        or_(MaterialAssetFile.asset_group_id.in_(group_ids), MaterialAssetFile.config_version_id.in_(version_ids)),
    ).order_by(MaterialAssetFile.created_at_utc, MaterialAssetFile.asset_file_id)).all()
    files = [file for file, _ in file_sizes]
    auto_ids = {g.asset_group_id for g in groups if g.kind == "interior" and not g.interior_hex}
    covers = {}
    for file in files:
        if file.asset_group_id in auto_ids:
            covers.setdefault(file.asset_group_id, file.asset_file_id)
    colours = {gid: cover_hex(thumb) for gid, thumb in session.execute(
        select(MaterialAssetFile.asset_group_id, MaterialAssetFile.thumbnail).where(
            MaterialAssetFile.asset_file_id.in_(covers.values()), MaterialAssetFile.deleted_at_utc.is_(None))
    ) if thumb} if covers else {}
    return {"today": date.today().isoformat(), "materials": [{**m, "colours": list(m["colours"].values()), "interiors": list(m["interiors"].values())} for m in materials.values()],
        "usedBytes": sum(size for _, size in file_sizes),
        "activeCapacity": active_capacity(session) if editor else None,
        "trashCapacity": trash_capacity(session) if editor else None,
        "bindings": [{"id": str(b.binding_id), "materialKey": binding_material(b), "kind": b.kind, "colourKey": b.colour_key,
                      "groupId": str(b.asset_group_id) if b.asset_group_id else None, "versionId": str(b.config_version_id) if b.config_version_id else None, "rowVersion": b.row_version} for b in bindings],
        "groups": [{"id": str(g.asset_group_id), "brand": g.brand, "modelName": g.model_name, "kind": g.kind, "colourKey": g.colour_key, "name": g.name, "rowVersion": g.row_version,
                    "interiorHex": g.interior_hex or colours.get(g.asset_group_id),
                    "automaticSwatch": g.kind == "interior" and not g.interior_hex,
                    "references": [binding_material(b) for b in bindings if b.asset_group_id == g.asset_group_id],
                    "files": [file_metadata(f) for f in files if f.asset_group_id == g.asset_group_id]} for g in groups],
        "versions": [{"id": str(v.version_id), "brand": v.brand, "modelName": v.model_name, "bomTemplate": v.material_no, "number": v.version_no,
                      "parentId": str(v.parent_version_id) if v.parent_version_id else None, "createdBy": v.created_by, "createdAt": v.created_at_utc.isoformat(), "source": v.notes,
                      "references": [binding_material(b) for b in bindings if b.config_version_id == v.version_id],
                      "files": [file_metadata(f) for f in files if f.config_version_id == v.version_id]} for v in versions]}


def lock_material_binding(session: Session, material: dict, kind: str, key: str) -> MaterialAssetBinding | None:
    return session.execute(select(MaterialAssetBinding).where(
        MaterialAssetBinding.brand == material["brand"], MaterialAssetBinding.model_name == material["modelName"],
        MaterialAssetBinding.bom_template == material["bomTemplate"], MaterialAssetBinding.kind == kind,
        MaterialAssetBinding.colour_key == key).with_for_update()).scalar_one_or_none()


def replace_bindings(session: Session, materials: dict, changes: list[dict], username: str) -> None:
    if not changes or len(changes) > 100:
        raise HTTPException(422, "Choose 1–100 links / 请选择1–100处关联")
    identities = [(c["materialKey"], c["kind"], c["colourKey"]) for c in changes]
    if len(set(identities)) != len(identities):
        raise HTTPException(422, "Duplicate links / 关联重复")
    # Album/version locks serialize new references with deletion, across the whole transaction.
    groups = {id: group_access(session, UUID(id), materials, editor=True, lock=True) for id in sorted({c["groupId"] for c in changes if c.get("groupId")})}
    versions = {id: version_access(session, UUID(id), materials, lock=True) for id in sorted({c["versionId"] for c in changes if c.get("versionId")})}
    planned = []
    for change in sorted(changes, key=lambda c: (c["materialKey"], c["kind"], c["colourKey"])):
        material = require_material(materials, change["materialKey"])
        if material["issues"]:
            raise HTTPException(409, "Resolve conflicting BOM fields first / 请先核对BOM字段")
        kind, key = change["kind"], change["colourKey"]
        if kind == "config":
            version = versions.get(change.get("versionId"))
            if key or change.get("groupId") or (version and (version.brand, version.model_name) != (material["brand"], material["modelName"])):
                raise HTTPException(422, "Reuse a configuration from the same model / 配置复用须来自同Model")
        elif kind in {"exterior", "interior"}:
            group = groups.get(change.get("groupId"))
            allowed = material["colours"] if kind == "exterior" else material["interiors"]
            if key not in allowed or change.get("versionId") or (group and (group.brand, group.model_name, group.kind, group.colour_key) != (material["brand"], material["modelName"], kind, key)):
                raise HTTPException(422, "Use an existing same-model colour / 仅可关联同Model的既有色码")
        else:
            raise HTTPException(422, "Invalid link kind / 关联类型无效")
        current = lock_material_binding(session, material, kind, key)
        if (current.row_version if current else 0) != change["rowVersion"]:
            raise HTTPException(409, "Links changed; reload without discarding input / 关联已变化，请重读；输入保留")
        planned.append((material, change, current))
    for material, change, current in planned:
        if not change.get("groupId") and not change.get("versionId"):
            if current:
                session.delete(current)
            continue
        if current is None:
            current = MaterialAssetBinding(brand=material["brand"], model_name=material["modelName"], bom_template=material["bomTemplate"], kind=change["kind"], colour_key=change["colourKey"], row_version=0, updated_by=username)
            session.add(current)
        current.asset_group_id = UUID(change["groupId"]) if change.get("groupId") else None
        current.config_version_id = UUID(change["versionId"]) if change.get("versionId") else None
        current.row_version += 1
        current.updated_by = username


def prepare_image(content: bytes) -> tuple[str, bytes, bytes, bytes]:
    """Decode once with bounded work, retain originals, never serve originals as thumbnails."""
    from PIL import Image, ImageCms, ImageOps, UnidentifiedImageError
    from pillow_heif import register_heif_opener
    register_heif_opener(thumbnails=False)
    if not content or len(content) > MAX_FILE_BYTES:
        raise HTTPException(422, "Each image must be under 100 MiB / 单图须小于100MiB")
    try:
        with _IMAGE_WORKERS, Image.open(io.BytesIO(content)) as original:
            mime = IMAGE_FORMATS.get(original.format or "")
            if not mime or original.width * original.height > 80_000_000:
                raise ValueError("Unsupported format or over 80 megapixels")
            original.draft("RGB", (4096, 4096))
            original.thumbnail((4096, 4096))
            with ImageOps.exif_transpose(original) as image:
                profile, mode = image.info.get("icc_profile"), "RGBA" if "A" in image.getbands() else "RGB"
                converted = ImageCms.profileToProfile(image, ImageCms.ImageCmsProfile(io.BytesIO(profile)), ImageCms.createProfile("sRGB"), outputMode=mode) if profile else image.convert(mode)
                with converted as display:
                    display.info.clear()
                    stored = content
                    if len(content) > MAX_STORED_PHOTO_BYTES:
                        master = io.BytesIO(); display.save(master, "WEBP", quality=88)
                        for quality in (80, 72, 64):
                            if master.tell() <= MAX_STORED_PHOTO_BYTES: break
                            master = io.BytesIO(); display.save(master, "WEBP", quality=quality)
                        while master.tell() > MAX_STORED_PHOTO_BYTES:
                            display.thumbnail((max(1, int(display.width * .85)), max(1, int(display.height * .85))))
                            master = io.BytesIO(); display.save(master, "WEBP", quality=80)
                        mime, stored = "image/webp", master.getvalue()
                    display.thumbnail((2048, 2048))
                    output = io.BytesIO(); display.save(output, "WEBP", quality=82)
                    display.thumbnail((480, 480))
                    thumb = io.BytesIO(); display.save(thumb, "WEBP", quality=75)
                    return mime, stored, thumb.getvalue(), output.getvalue()
    except (UnidentifiedImageError, OSError, ValueError, Image.DecompressionBombError, ImageCms.PyCMSError) as exc:
        raise HTTPException(422, "Unsupported/damaged image or over 80 megapixels / 图片格式不支持、损坏或超过8000万像素") from exc


def validate_image(content: bytes) -> str:
    return prepare_image(content)[0]


def add_photos(session: Session, group: MaterialAssetGroup, files: list[tuple[str, bytes]], username: str, *, expected_row_version: int | None = None) -> list[MaterialAssetFile]:
    if expected_row_version is not None and expected_row_version != group.row_version:
        raise HTTPException(409, "Photo group changed; reload / 图片组已变化，请重读")
    if not 1 <= len(files) <= 16 or sum(len(data) for _, data in files) > MAX_GROUP_BYTES:
        raise HTTPException(422, "Upload 1–16 images, at most 32 MiB / 每次1–16张，总计不超过32MiB")
    validated = [(name, data, prepare_image(data)) for name, data in files]
    created = []
    for filename, original, (mime, content, thumbnail, display) in validated:
        name = Path(filename).with_suffix(".webp").name if content != original else Path(filename).name
        file = MaterialAssetFile(asset_group_id=group.asset_group_id, filename=name[:255], content_type=mime,
                                 sha256=hashlib.sha256(content).hexdigest(), content=content, thumbnail=thumbnail, display_image=display, created_by=username)
        session.add(file); created.append(file)
    group.row_version += 1
    return created


def create_photo_group(session: Session, materials: dict, target: dict, files: list[tuple[str, bytes]], username: str, name: str | None = None) -> tuple[MaterialAssetGroup, list[MaterialAssetFile]]:
    material = require_material(materials, target["materialKey"])
    kind, key = target["kind"], target["colourKey"]
    allowed = material["colours"] if kind == "exterior" else material["interiors"] if kind == "interior" else {}
    if key not in allowed:
        raise HTTPException(422, "Use an existing BOM colour / 请使用既有BOM色码")
    group = MaterialAssetGroup(brand=material["brand"], model_name=material["modelName"], kind=kind, colour_key=key,
                               name=name or key.split(":", 1)[-1] + " · " + kind, created_by=username)
    session.add(group); session.flush()
    created = add_photos(session, group, files, username)
    replace_bindings(session, materials, [{"materialKey": target["materialKey"], "kind": kind, "colourKey": key,
                     "groupId": str(group.asset_group_id), "versionId": None, "rowVersion": target["rowVersion"]}], username)
    return group, created


def _material_matrix(sheet) -> dict:
    """Read a material matrix into the existing immutable configuration snapshot."""
    def fail(address: str, message: str):
        raise ValueError(f"Configuration!{address}: {message}")

    if sheet.merged_cells.ranges:
        fail(str(next(iter(sheet.merged_cells.ranges))), "Unmerge cells / 请取消合并单元格")
    rows = list(sheet.iter_rows())
    if not rows or [cell.value for cell in rows[0][:3]] != ["Category", "Feature", "Unit"]:
        fail("A1:C1", "Expected Category, Feature, Unit / 首三列须为Category、Feature、Unit")
    trims, names = [], set()
    for cell in rows[0][3:]:
        name = str(cell.value or "").strip().upper()
        if not re.fullmatch(r"[A-Z0-9_-]+\*\*[A-Z0-9_-]+", name) or name in names:
            fail(cell.coordinate, "Use a unique ** base material / 须填写不重复的完整**基准物料号")
        names.add(name)
        trims.append({"source_column": cell.column - 1, "full_trim_name": name})
    if not trims:
        fail("D1", "Add a ** base material / 请添加**基准物料列")
    values, keys = [], set()
    for row in rows[1:]:
        if all(cell.value is None for cell in row):
            continue
        for cell in row:
            if cell.data_type in {"f", "e"}:
                fail(cell.coordinate, "Paste values; formulas/errors are not accepted / 请粘贴值，不接受公式或错误值")
        category, feature, unit = [str(cell.value).strip() if cell.value is not None else "" for cell in row[:3]]
        if not category or not feature:
            fail(f"A{row[0].row}:B{row[0].row}", "Category and Feature required / 类别与配置项必填")
        key = (category, feature)
        if key in keys:
            fail(f"B{row[0].row}", "Duplicate Category + Feature / 类别与配置项重复")
        keys.add(key)
        for cell in row[3:]:
            raw = str(cell.value).strip() if cell.value is not None else ""
            availability, normalized, inferred_unit = classify_availability(raw)
            if unit and inferred_unit and unit.casefold() != inferred_unit.casefold():
                fail(cell.coordinate, "Value unit differs from Unit column / 数值单位与Unit列不一致")
            values.append({"category": category, "feature_name": feature, "feature_code": None,
                           "raw_value": raw, "normalized_value": normalized, "availability": availability,
                           "unit": unit or inferred_unit, "source_sheet": sheet.title,
                           "source_row": cell.row, "source_column": cell.column_letter})
    if not values:
        fail("A2", "Add configuration items / 请填写配置项")
    return {"trims": trims, "values": values, "warnings": []}


def parse_configuration(content: bytes, filename: str, source_column: int | None = None, target_template: str | None = None, source_sheet: str | None = None) -> dict:
    if not content or len(content) > MAX_CONFIG_BYTES or Path(filename).suffix.lower() != ".xlsx":
        raise HTTPException(422, "Use an XLSX under 32 MiB / 请使用32MiB以内XLSX配置表")
    try:
        with ZipFile(io.BytesIO(content)) as archive:
            if sum(i.file_size for i in archive.infolist()) > 64 * 1024 * 1024 or any("vbaProject" in name for name in archive.namelist()):
                raise ValueError("Unsupported workbook size/macros")
            external_links = any("externalLinks/" in name for name in archive.namelist())
        with TemporaryDirectory(prefix="material-config-") as directory:
            path = Path(directory) / "config.xlsx"
            path.write_bytes(content)
            book = load_workbook(path, data_only=False, keep_links=False)
            try:
                if external_links and any(cell.data_type == "f" for sheet in book for row in sheet for cell in row):
                    raise ValueError("External-link workbooks must contain values only / 含外链记录的工作簿须粘贴为值")
                standard = "Configuration" in book.sheetnames
                material_headers = standard or "在售可控资源表" not in book.sheetnames
                result = _material_matrix(book["Configuration"]) if standard else parse_countersign_matrix(book) if material_headers else None
            finally:
                book.close()
            if result is None:
                result = parse_config_matrix(path)
                for value in result["values"]:
                    value["source_sheet"] = "在售可控资源表"
            if external_links:
                result["warnings"].append("Unused external-link records ignored; no external files opened / 已忽略无公式的残留外链，未读取外部文件")
    except (BadZipFile, ValueError, KeyError, OSError, IndexError) as exc:
        raise HTTPException(422, "Configuration cannot be parsed / 配置表无法解析：" + str(exc)[:300]) from exc
    columns, by_column = [], {}
    for value in result["values"]:
        by_column.setdefault((value.get("source_sheet", "Configuration"), value["source_column"]), []).append(value)
    for item in result["trims"]:
        sheet = item.get("source_sheet", "Configuration" if standard else "在售可控资源表")
        cells = by_column.get((sheet, get_column_letter(item["source_column"] + 1)), [])
        materials = item.get("material_codes", [item["full_trim_name"]] if standard else [])
        issues = list(item.get("issues", []))
        seen = {}
        for cell in cells:
            key = (cell["category"], cell["feature_name"])
            if key in seen:
                issues.append(f'{sheet}!{cell["source_column"]}{seen[key]},{cell["source_column"]}{cell["source_row"]}: Duplicate {cell["feature_name"]} / 同类别配置项重复，请核对源表')
            seen[key] = cell["source_row"]
        columns.append({"column": item["source_column"], "sheet": sheet, "name": item["full_trim_name"],
                        "materials": materials, "hidden": item.get("source_hidden", False), "issues": issues,
                        "matchesTarget": not target_template or not material_headers or target_template.strip().upper() in materials,
                        "featureCount": len(cells), "filledCount": sum(bool(v["raw_value"].strip()) for v in cells), "sample": cells[:6]})
    matches = [c for c in columns if material_headers and c["matchesTarget"] and not c["hidden"] and not c["issues"]]
    matched = matches[0] if len(matches) == 1 and target_template else None
    if source_column is None:
        warnings = result["warnings"] + ([f"No column for {target_template} / 未找到目标基准物料列"] if target_template and material_headers and not any(c["matchesTarget"] for c in columns) else [])
        return {"columns": columns, "warnings": warnings, "suggestedColumn": matched["column"] if matched else None,
                "suggestedSheet": matched["sheet"] if matched else None, "materialHeaders": material_headers}
    selected = [c for c in columns if c["column"] == source_column and (source_sheet is None or c["sheet"] == source_sheet)]
    if len(selected) != 1:
        raise HTTPException(422, "Choose the exact worksheet and configuration column / 请选择具体工作表与配置列")
    chosen = selected[0]
    if material_headers and not chosen["matchesTarget"]:
        raise HTTPException(422, f'{chosen["sheet"]}!{get_column_letter(source_column + 1)}: Material does not match {target_template} / 物料列与上传目标不符')
    if chosen["issues"]:
        raise HTTPException(422, "\n".join(chosen["issues"]))
    source_letter = get_column_letter(source_column + 1)
    values = by_column.get((chosen["sheet"], source_letter), [])
    keys = [(v["category"], v["feature_name"]) for v in values]
    if not values or len(set(keys)) != len(keys) or not any(v["raw_value"].strip() for v in values):
        raise HTTPException(422, "Empty or ambiguous configuration column / 配置列为空或有重复字段，请核对源文件")
    return {"column": selected[0], "values": values, "warnings": result["warnings"]}


def create_configuration(session: Session, material: dict, parsed: dict, content: bytes, filename: str, username: str) -> ConfigVersion:
    identity = "|".join([material["brand"], material["modelName"], material["bomTemplate"]])
    trim = session.execute(select(VehicleTrim).where(VehicleTrim.identity_key == identity).with_for_update()).scalars().first()
    if trim is None:
        trim = VehicleTrim(identity_key=identity, material_no=material["bomTemplate"], brand=material["brand"], model_name=material["modelName"],
                           trim_name=material["version"], full_trim_name=identity, status="active")
        config_repo.add_vehicle_trim(session, trim)
        session.flush()
    previous = session.execute(select(ConfigVersion).where(ConfigVersion.trim_id == trim.trim_id).order_by(ConfigVersion.version_no.desc())).scalars().first()
    version = ConfigVersion(trim_id=trim.trim_id, identity_key=identity, material_no=material["bomTemplate"], brand=material["brand"], model_name=material["modelName"],
        trim_name=material["version"], status="published", version_no=previous.version_no + 1 if previous else 1,
        parent_version_id=previous.version_id if previous else None, created_by=username, notes=parsed["column"]["name"], values_snapshot_json=parsed["values"])
    session.add(version)
    session.flush()
    session.add(MaterialAssetFile(config_version_id=version.version_id, filename=Path(filename).name[:255], content_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                                  sha256=hashlib.sha256(content).hexdigest(), content=content, created_by=username))
    return version


def attach_configuration(session: Session, materials: dict, material_key: str, content: bytes, filename: str, column: int, row_version: int, username: str, source_sheet: str | None = None) -> ConfigVersion:
    material = require_material(materials, material_key)
    version = create_configuration(session, material, parse_configuration(content, filename, column, material["bomTemplate"], source_sheet), content, filename, username)
    replace_bindings(session, materials, [{"materialKey": material_key, "kind": "config", "colourKey": "", "groupId": None,
                     "versionId": str(version.version_id), "rowVersion": row_version}], username)
    return version


def compare_versions(versions: list[ConfigVersion]) -> list[dict]:
    maps = [{(v["category"], v["feature_name"]): v for v in version.values_snapshot_json or []} for version in versions]
    keys = sorted({key for mapping in maps for key in mapping})
    rows = []
    for category, name in keys:
        cells = [mapping.get((category, name)) for mapping in maps]
        rows.append({"category": category, "featureName": name,
                     "featureNameEn": next((cell["feature_name_en"] for cell in cells if cell and cell.get("feature_name_en")), None), "values": cells})
    return rows


def stored_bytes():
    return func.octet_length(MaterialAssetFile.content) + func.coalesce(func.octet_length(MaterialAssetFile.thumbnail), 0) + func.coalesce(func.octet_length(MaterialAssetFile.display_image), 0)


def active_capacity(session: Session) -> dict:
    used = session.scalar(select(func.sum(stored_bytes())).where(MaterialAssetFile.deleted_at_utc.is_(None))) or 0
    return {"usedBytes": used, "maxBytes": ACTIVE_MAX_BYTES}


def enforce_active_capacity(session: Session) -> None:
    # Serialize the check through commit, including concurrent restores and chunked uploads.
    session.flush()
    if session.bind.dialect.name == "postgresql":
        session.execute(select(func.pg_advisory_xact_lock(1870521063)))
    if active_capacity(session)["usedBytes"] > ACTIVE_MAX_BYTES:
        session.rollback()
        raise HTTPException(409, "Material Assets budget exceeded; free space first / 在用资料超出容量预算，请先释放空间")


def trash_usage(session: Session) -> int:
    return session.scalar(select(func.coalesce(func.sum(stored_bytes()), 0)).where(MaterialAssetFile.deleted_at_utc.is_not(None))) or 0


def trash_capacity(session: Session) -> dict:
    return {"usedBytes": trash_usage(session), "maxBytes": TRASH_MAX_BYTES}


def move_to_trash(session: Session, files: list[MaterialAssetFile], username: str) -> None:
    # One shared quota across both folders, serialized even when the bin is empty.
    if session.bind.dialect.name == "postgresql":
        session.execute(select(func.pg_advisory_xact_lock(1870521063)))
    ids = [f.asset_file_id for f in files if f.deleted_at_utc is None]
    size = session.scalar(select(func.sum(stored_bytes())).where(MaterialAssetFile.asset_file_id.in_(ids))) or 0
    if trash_usage(session) + size > TRASH_MAX_BYTES:
        raise HTTPException(409, "Recycle bin is full (2 GB); clear space or contact admin. Nothing deleted. / 回收站已满（2GB），请先清理或联系管理员；本次未删除")
    for file in files:
        if file.deleted_at_utc is None:
            file.deleted_at_utc = datetime.now(timezone.utc)
            file.deleted_by = username


def trash_file_access(session: Session, file_id: UUID, materials: dict) -> MaterialAssetFile:
    file = session.get(MaterialAssetFile, file_id)
    if not file or not file.deleted_at_utc:
        raise HTTPException(404, "Deleted file unavailable / 回收站文件不可用")
    if file.asset_group_id:
        group_access(session, file.asset_group_id, materials, editor=True, lock=True, include_deleted=True)
    else:
        version_access(session, file.config_version_id, materials, lock=True, include_deleted=True)
    # Parent before file, the same order as upload/remove; avoid restore/delete lock inversion.
    file = session.scalar(select(MaterialAssetFile).where(MaterialAssetFile.asset_file_id == file_id).with_for_update().execution_options(populate_existing=True))
    if file is None:
        raise HTTPException(404, "Deleted file unavailable / 回收站文件不可用")
    if not file.deleted_at_utc:
        raise HTTPException(409, "File already restored; reload / 文件已恢复，请重读")
    return file


def read_trash(session: Session, materials: dict) -> dict:
    files = session.execute(select(MaterialAssetFile, stored_bytes()).where(MaterialAssetFile.deleted_at_utc.is_not(None)).order_by(MaterialAssetFile.deleted_at_utc.desc())).all()
    entries = []
    models = {(m["brand"], m["modelName"]) for m in materials.values()}
    bases = {(m["brand"], m["modelName"], m["bomTemplate"]) for m in materials.values()}
    linked_versions = {binding.config_version_id for binding in session.scalars(select(MaterialAssetBinding)) if binding_material(binding) in materials}
    for file, size in files:
        if file.asset_group_id:
            owner = session.get(MaterialAssetGroup, file.asset_group_id)
            if not owner or (owner.brand, owner.model_name) not in models:
                continue
            folder, label = "photos", owner.name
        else:
            owner = session.get(ConfigVersion, file.config_version_id)
            if not owner or ((owner.brand, owner.model_name, owner.material_no) not in bases and owner.version_id not in linked_versions):
                continue
            folder, label = "configurations", owner.material_no
        entries.append({**file_metadata(file), "folder": folder, "modelName": owner.model_name, "label": label,
                        "bytes": size, "deletedAt": file.deleted_at_utc.isoformat(), "deletedBy": file.deleted_by})
    return {**trash_capacity(session), "entries": entries}
