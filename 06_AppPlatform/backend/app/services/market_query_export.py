import csv
import io
import json

from openpyxl import Workbook
from openpyxl.cell import WriteOnlyCell

from app.api.market_query_schemas import MarketExport
from app.core.config import MAX_EXPORT_ROWS
from app.services.market_query_service import _error, market_query

MIME = {
    "csv": "text/csv",
    "json": "application/json",
    "xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
}


def export_market_query(request: MarketExport) -> tuple[bytes, dict]:
    result = market_query(request.query, export_cap=min(request.max_rows, MAX_EXPORT_ROWS))
    kind = request.format
    headers, rows = result["columns"], result["items"]
    if len(json.dumps(rows, ensure_ascii=False).encode()) > 5_000_000:
        _error("export_size_limit", hint="Narrow the period or fields before exporting.")
    if kind == "json":
        content = json.dumps(result, ensure_ascii=False, allow_nan=False).encode()
    elif kind == "csv":
        stream = io.StringIO()
        writer = csv.writer(stream)
        writer.writerow([_csv_cell(field) for field in headers])
        writer.writerows([_csv_cell(row.get(field)) for field in headers] for row in rows)
        content = stream.getvalue().encode("utf-8-sig")
    else:
        book = Workbook(write_only=True)
        sheet = book.create_sheet("Data")
        sheet.append([_xlsx_cell(sheet, field) for field in headers])
        for row in rows:
            sheet.append([_xlsx_cell(sheet, row.get(field)) for field in headers])
        info = book.create_sheet("Source")
        info.append(["Dataset version", result["datasetVersion"]])
        info.append(["Query ID", result["queryId"]])
        info.append(["Filters", json.dumps(result["effectiveFilters"], ensure_ascii=False)])
        info.append(["Markets with coverage gaps", ", ".join(result["countriesWithCoverageGaps"])])
        out = io.BytesIO()
        book.save(out)
        content = out.getvalue()
    if len(content) > 5_000_000:
        _error("export_size_limit", hint="Narrow the period or fields before exporting.")
    return content, {
        "filename": f"ojeur-{request.query.dataset}-{result['queryId'][:12]}.{kind}",
        "mimeType": MIME[kind], "rows": result["total"],
        "datasetVersion": result["datasetVersion"], "queryId": result["queryId"],
    }


def _csv_cell(value):
    if isinstance(value, str) and (value.startswith(("\t", "\r", "\n")) or value.lstrip().startswith(("=", "+", "-", "@"))):
        return "'" + value
    return value


def _xlsx_cell(sheet, value):
    if isinstance(value, str):
        cell = WriteOnlyCell(sheet, value=value)
        cell.data_type = "s"
        return cell
    return value
