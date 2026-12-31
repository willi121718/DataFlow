import csv
from collections.abc import Iterable
from decimal import Decimal
from io import BytesIO, StringIO
from typing import Literal
from uuid import UUID

from openpyxl import Workbook
from sqlalchemy.orm import Session

from dataflow.etl.models import SalesOutcome
from dataflow.ingestion.models import ValidatedRecord

from .service import canonical_query, completed_run

FIELDS = ("source_record", "transaction_id", "product", "quantity", "price", "total_amount")
type ExportRow = tuple[int, str, str, int, Decimal, Decimal]
type ExportFormat = Literal["csv", "xlsx"]
FORMULA_PREFIXES = ("=", "+", "-", "@", "\t", "\r", "\n", "＝", "＋", "－", "＠")
MEDIA_TYPES = {
    "csv": "text/csv",
    "xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
}


def csv_text(value: str) -> str:
    if value.startswith(FORMULA_PREFIXES) or value.lstrip(" \t\r\n\v\f\ufeff\u00a0").startswith(
        FORMULA_PREFIXES
    ):
        return "'" + value
    return value


def csv_bytes(rows: Iterable[ExportRow]) -> bytes:
    target = StringIO(newline="")
    writer = csv.writer(target, quoting=csv.QUOTE_ALL)
    writer.writerow(FIELDS)
    for source, identifier, product, quantity, price, total in rows:
        writer.writerow(
            (
                source,
                csv_text(identifier),
                csv_text(product),
                quantity,
                format(price, ".2f"),
                format(total, ".2f"),
            )
        )
    return target.getvalue().encode("utf-8")


def xlsx_bytes(rows: Iterable[ExportRow]) -> bytes:
    workbook = Workbook()
    worksheet = workbook.active
    worksheet.title = "Processed sales"
    worksheet.append(FIELDS)
    for row_number, (source, identifier, product, quantity, price, total) in enumerate(
        rows, start=2
    ):
        worksheet.append(
            (source, identifier, product, quantity, format(price, ".2f"), format(total, ".2f"))
        )
        for column in (2, 3, 5, 6):
            cell = worksheet.cell(row_number, column)
            cell.data_type = "s"
            cell.number_format = "@"
    worksheet.freeze_panes = "A2"
    worksheet.auto_filter.ref = worksheet.dimensions
    target = BytesIO()
    workbook.save(target)
    workbook.close()
    return target.getvalue()


def export_bytes(session: Session, run_id: UUID, format: ExportFormat) -> bytes:
    completed_run(session, run_id)
    statement = canonical_query(
        run_id,
        SalesOutcome.source_record,
        ValidatedRecord.transaction_id,
        ValidatedRecord.product,
        ValidatedRecord.quantity,
        ValidatedRecord.price,
        SalesOutcome.total_amount,
    ).order_by(SalesOutcome.source_record)
    rows = session.execute(statement).tuples()
    return csv_bytes(rows) if format == "csv" else xlsx_bytes(rows)
