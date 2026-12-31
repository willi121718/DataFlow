import csv
import io
from decimal import Decimal

from openpyxl import load_workbook

from dataflow.analytics.export import FIELDS, csv_bytes, xlsx_bytes


def test_exports_preserve_identifiers_precision_and_formula_safety() -> None:
    total = Decimal("21474836469978525163.53")
    rows = [
        (4, "0007", "=1+1", 2147483647, Decimal("9999999999.99"), total),
        (5, "＠reference", " Kopi", 1, Decimal("0.10"), Decimal("0.10")),
    ]
    csv_rows = list(csv.reader(io.StringIO(csv_bytes(rows).decode("utf-8"))))
    assert tuple(csv_rows[0]) == FIELDS
    assert csv_rows[1][1:3] == ["0007", "'=1+1"]
    assert csv_rows[2][1] == "'＠reference"
    assert csv_rows[1][-1] == str(total)

    book = load_workbook(io.BytesIO(xlsx_bytes(rows)))
    sheet = book.active
    assert tuple(cell.value for cell in sheet[1]) == FIELDS
    assert sheet["B2"].value == "0007"
    assert sheet["C2"].value == "=1+1"
    assert sheet["F2"].value == str(total)
    assert [sheet[f"{col}2"].data_type for col in "ABCDEF"] == ["n", "s", "s", "n", "s", "s"]
    assert sheet["B3"].data_type == "s"
    book.close()
