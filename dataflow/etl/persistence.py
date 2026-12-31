from uuid import UUID

from sqlalchemy.orm import Session

from .models import SalesOutcome
from .transformation import Outcome


def save_outcomes(
    session: Session, run_id: UUID, ingestion_id: UUID, outcomes: list[Outcome]
) -> None:
    canonical = []
    issues = []
    for outcome in outcomes:
        record = SalesOutcome(
            run_id=run_id,
            ingestion_id=ingestion_id,
            source_record=outcome.source_record,
            kind=outcome.kind,
            canonical_source_record=outcome.canonical_source_record,
            total_amount=outcome.total_amount,
        )
        (canonical if outcome.kind == "processed" else issues).append(record)

    session.add_all(canonical)
    session.flush()
    session.add_all(issues)
    session.flush()
