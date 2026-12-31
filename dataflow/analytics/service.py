from decimal import ROUND_HALF_UP, Context, Decimal, localcontext
from uuid import UUID

from pydantic import BaseModel
from sqlalchemy import and_, func, select
from sqlalchemy.orm import Session

from dataflow.etl.models import ETLExecution, SalesOutcome
from dataflow.etl.quality import QualityReport
from dataflow.etl.service import ETLProblem, ExecutionView
from dataflow.ingestion.models import IngestionRun, ValidatedRecord
from dataflow.ingestion.service import RunView

ZERO = Decimal("0.00")


class Summary(BaseModel):
    total_revenue: Decimal
    total_quantity: int
    transaction_count: int
    unique_products: int
    average_transaction_value: Decimal
    ingestion: RunView
    etl: ExecutionView


class Product(BaseModel):
    rank: int
    product: str
    revenue: Decimal
    quantity: int
    transaction_count: int


def completed_run(session: Session, run_id: UUID) -> ETLExecution:
    run = session.get(ETLExecution, run_id)
    if run is None:
        raise ETLProblem(404, "etl_run_not_found", "The ETL execution was not found.")
    if run.status != "completed" or run.quality is None:
        raise ETLProblem(
            409, "analytics_unavailable", "Analytics requires a completed ETL execution."
        )
    return run


def canonical_query(run_id: UUID, *columns):
    return (
        select(*columns)
        .select_from(SalesOutcome)
        .join(
            ValidatedRecord,
            and_(
                ValidatedRecord.ingestion_id == SalesOutcome.ingestion_id,
                ValidatedRecord.source_record == SalesOutcome.source_record,
            ),
        )
        .where(SalesOutcome.run_id == run_id, SalesOutcome.kind == "processed")
    )


def summary(session: Session, run_id: UUID) -> Summary:
    run = completed_run(session, run_id)
    ingestion = session.get(IngestionRun, run.ingestion_id)
    quality = QualityReport.model_validate(run.quality)
    with localcontext(Context(prec=40)):
        average = (
            (quality.total_revenue / quality.processed_records).quantize(
                ZERO, rounding=ROUND_HALF_UP
            )
            if quality.processed_records
            else ZERO
        )
    return Summary(
        total_revenue=quality.total_revenue,
        total_quantity=quality.total_quantity,
        transaction_count=quality.processed_records,
        unique_products=quality.unique_products,
        average_transaction_value=average,
        ingestion=RunView.model_validate(ingestion),
        etl=ExecutionView.model_validate(run),
    )


def products(session: Session, run_id: UUID) -> list[Product]:
    completed_run(session, run_id)
    revenue = func.sum(SalesOutcome.total_amount)
    statement = (
        canonical_query(
            run_id,
            ValidatedRecord.product,
            revenue,
            func.sum(ValidatedRecord.quantity),
            func.count(),
        )
        .group_by(ValidatedRecord.product)
        .order_by(revenue.desc(), ValidatedRecord.product)
    )
    return [
        Product(
            rank=index, product=name, revenue=amount, quantity=quantity, transaction_count=count
        )
        for index, (name, amount, quantity, count) in enumerate(session.execute(statement), start=1)
    ]
