from dataclasses import dataclass
from decimal import Context, Decimal, Inexact, localcontext
from typing import Literal

from dataflow.ingestion.records import Transaction

from .extraction import SourceSale

RULES_VERSION = "sales-v1.0.0"
MONEY_PRECISION = 40

type Classification = Literal["processed", "duplicate", "conflict"]


@dataclass(frozen=True)
class Outcome:
    source_record: int
    transaction: Transaction
    kind: Classification
    canonical_source_record: int | None = None
    total_amount: Decimal | None = None


def transform(records: list[SourceSale]) -> list[Outcome]:
    canonical: dict[str, Outcome] = {}
    outcomes: list[Outcome] = []
    with localcontext(Context(prec=MONEY_PRECISION)) as context:
        context.traps[Inexact] = True
        for row in sorted(records, key=lambda item: item.source_record):
            transaction = Transaction.model_validate(row, from_attributes=True)
            first = canonical.get(transaction.transaction_id)
            if first is None:
                outcome = Outcome(
                    row.source_record,
                    transaction,
                    "processed",
                    total_amount=transaction.price * transaction.quantity,
                )
                canonical[transaction.transaction_id] = outcome
            else:
                kind = "duplicate" if transaction == first.transaction else "conflict"
                outcome = Outcome(row.source_record, transaction, kind, first.source_record)
            outcomes.append(outcome)
    return outcomes
