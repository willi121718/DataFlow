from decimal import ROUND_HALF_UP, Context, Decimal, Inexact, localcontext

from pydantic import BaseModel

from .transformation import MONEY_PRECISION, Outcome

HUNDREDTH = Decimal("0.01")
ZERO = Decimal("0.00")


class QualityReport(BaseModel):
    ingestion_total_records: int
    input_validated_records: int
    ingestion_rejected_records: int
    processed_records: int
    duplicate_records: int
    conflicting_records: int
    total_quantity: int
    total_revenue: Decimal
    unique_products: int
    min_price: Decimal | None
    max_price: Decimal | None
    acceptance_rate: Decimal
    duplicate_rate: Decimal
    conflict_rate: Decimal


def rate(count: int, denominator: int) -> Decimal:
    if denominator == 0:
        return ZERO
    return (Decimal(count) * 100 / denominator).quantize(HUNDREDTH, rounding=ROUND_HALF_UP)


def profile(
    outcomes: list[Outcome],
    *,
    input_validated_records: int,
    ingestion_rejected_records: int,
    ingestion_total_records: int,
) -> QualityReport:
    processed = [row for row in outcomes if row.kind == "processed"]
    duplicates = sum(row.kind == "duplicate" for row in outcomes)
    conflicts = sum(row.kind == "conflict" for row in outcomes)
    if (
        len(processed) + duplicates + conflicts != input_validated_records
        or input_validated_records + ingestion_rejected_records != ingestion_total_records
    ):
        raise ValueError("Ingestion and ETL record counts do not reconcile.")

    prices = [row.transaction.price for row in processed]
    with localcontext(Context(prec=MONEY_PRECISION)) as context:
        context.traps[Inexact] = True
        amounts = [row.total_amount for row in processed if row.total_amount is not None]
        if len(amounts) != len(processed):
            raise ValueError("Each processed record must have a total amount.")
        revenue = sum(amounts, ZERO)
        context.traps[Inexact] = False  # Only presentation rates may round.
        return QualityReport(
            ingestion_total_records=ingestion_total_records,
            input_validated_records=input_validated_records,
            ingestion_rejected_records=ingestion_rejected_records,
            processed_records=len(processed),
            duplicate_records=duplicates,
            conflicting_records=conflicts,
            total_quantity=sum(row.transaction.quantity for row in processed),
            total_revenue=revenue,
            unique_products=len({row.transaction.product for row in processed}),
            min_price=min(prices, default=None),
            max_price=max(prices, default=None),
            acceptance_rate=rate(len(processed), input_validated_records),
            duplicate_rate=rate(duplicates, input_validated_records),
            conflict_rate=rate(conflicts, input_validated_records),
        )
