import csv
import io
import json

from openpyxl import Workbook
from openpyxl.cell import WriteOnlyCell
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
from openpyxl.styles import Font, PatternFill
from openpyxl.utils import get_column_letter

from app.api.market_query_schemas import ChartSheet, ChartTable, MarketExport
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


def export_chart_table(table: ChartTable) -> bytes:
    """The first row and column are WPS chart series and categories, respectively."""
    sheets = {"Data": table}
    if table.breakdown is not None:
        sheets["Breakdown"] = table.breakdown
    if (sum(len(t.rows) for t in sheets.values()) > MAX_EXPORT_ROWS
            or sum(len(t.headers) * len(t.rows) for t in sheets.values()) > 250_000
            or len(table.model_dump_json().encode()) > 5_000_000):
        _error("export_size_limit", hint="Select fewer series or a shorter period.")
    if any(len(row) != len(t.headers) for t in sheets.values() for row in t.rows):
        _error("invalid_chart_table")
    if any(isinstance(v, str) and ILLEGAL_CHARACTERS_RE.search(v)
           for t in sheets.values() for row in [t.headers, *t.rows] for v in row):
        _error("invalid_chart_label")

    book = Workbook(write_only=True)
    for title, data in sheets.items():
        _write_chart_sheet(book, title, data)
    out = io.BytesIO()
    book.save(out)
    return out.getvalue()


def _write_chart_sheet(book: Workbook, title: str, table: ChartSheet) -> None:
    sheet = book.create_sheet(title)
    sheet.freeze_panes = "B2"
    header = []
    for index, label in enumerate(table.headers, 1):
        width = max(15, len(label) + 4)
        if index == 1:
            width = max(width, max(len(str(row[0])) for row in table.rows) + 5)
        sheet.column_dimensions[get_column_letter(index)].width = min(65, width)
        cell = _xlsx_cell(sheet, label)
        cell.font = Font(bold=True, color="FFFFFF", size=10)
        cell.fill = PatternFill("solid", fgColor="153451")
        header.append(cell)
    sheet.append(header)
    for row in table.rows:
        cells = [_xlsx_cell(sheet, v) for v in row]
        if isinstance(row[0], str):
            cells[0].number_format = "@"
        if table.percentages:
            for i, value in enumerate(row[1:], 1):
                if isinstance(value, (float, int)):
                    cells[i] = WriteOnlyCell(sheet, value=value / 100)
                    cells[i].number_format = "0.00%"
        sheet.append(cells)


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
