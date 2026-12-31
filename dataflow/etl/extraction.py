from dataclasses import dataclass
from decimal import Decimal
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from dataflow.ingestion.models import ValidatedRecord


@dataclass(frozen=True)
class SourceSale:
    source_record: int
    transaction_id: str
    product: str
    quantity: int
    price: Decimal


def extract_sales(session: Session, ingestion_id: UUID) -> list[SourceSale]:
    statement = (
        select(
            ValidatedRecord.source_record,
            ValidatedRecord.transaction_id,
            ValidatedRecord.product,
            ValidatedRecord.quantity,
            ValidatedRecord.price,
        )
        .where(ValidatedRecord.ingestion_id == ingestion_id)
        .order_by(ValidatedRecord.source_record)
    )
    return [SourceSale(*row) for row in session.execute(statement)]
