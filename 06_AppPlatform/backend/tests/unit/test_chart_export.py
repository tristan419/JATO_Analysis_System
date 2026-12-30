from io import BytesIO

import pytest
from fastapi import HTTPException
from openpyxl import load_workbook

from app.api.market_query_schemas import ChartTable
from app.services.market_query_export import export_chart_table


def test_wps_series_categories_and_literal_labels():
    table = ChartTable(headers=["Market", "=EX30", "UT"], rows=[["Denmark", 0, None], ["=SUM(B1)", 12.5, 179]])
    sheet = load_workbook(BytesIO(export_chart_table(table))).active
    assert list(sheet.values) == [tuple(table.headers), *map(tuple, table.rows)]
    assert sheet["B1"].data_type == sheet["A3"].data_type == "s"
    assert sheet["B2"].data_type == sheet["C3"].data_type == "n"
    assert sheet.freeze_panes == "B2"


def test_percentages_are_numeric():
    table = ChartTable(headers=["Period", "Share"], rows=[["2026-06", 4.1]], percentages=True)
    sheet = load_workbook(BytesIO(export_chart_table(table))).active
    assert sheet["B2"].value == pytest.approx(0.041)
    assert sheet["B2"].number_format == "0.00%"


@pytest.mark.parametrize("rows", [[["2026-06"]], [["\x00", 0]], [[1, 2]] * 125001])
def test_bad_data_rejected_before_writing(rows):
    with pytest.raises(HTTPException) as exc:
        export_chart_table(ChartTable(headers=["Period", "Sales"], rows=rows))
    assert exc.value.status_code == 422
