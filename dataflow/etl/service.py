import logging
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, field_serializer
from sqlalchemy import func, select
from sqlalchemy.orm import Session, lazyload, sessionmaker

from dataflow.ingestion.models import IngestionRun

from .extraction import extract_sales
from .models import ETLExecution
from .persistence import save_outcomes
from .quality import profile
from .transformation import RULES_VERSION, transform

logger = logging.getLogger(__name__)


class ETLProblem(Exception):
    def __init__(self, status: int, code: str, message: str, run_id: UUID | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.run_id = run_id


class ExecutionView(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    ingestion_id: UUID
    rules_version: str
    status: Literal["processing", "completed", "failed"]
    error_code: str | None
    error_detail: str | None
    created_at: datetime
    finished_at: datetime | None

    @field_serializer("created_at", "finished_at", when_used="json")
    def utc_timestamp(self, value: datetime | None) -> datetime | None:
        return value.astimezone(UTC) if value is not None else None


def execute_run(
    sessions: sessionmaker[Session],
    ingestion_id: UUID,
    *,
    on_finish: Callable[[Session, ETLExecution, Exception | None], None] | None = None,
) -> tuple[ExecutionView, bool]:
    with sessions.begin() as session:
        key = func.hashtextextended(f"dataflow:etl:{ingestion_id}:{RULES_VERSION}", 0)
        if not session.scalar(select(func.pg_try_advisory_xact_lock(key))):
            raise ETLProblem(409, "etl_in_progress", "An ETL execution is already in progress.")

        source = session.get(IngestionRun, ingestion_id, options=[lazyload(IngestionRun.dataset)])
        if source is None:
            raise ETLProblem(404, "ingestion_not_found", "The ingestion run was not found.")
        if source.status != "completed" or source.total_records is None:
            raise ETLProblem(409, "ingestion_not_completed", "Use a completed ingestion run.")

        existing = session.scalar(
            select(ETLExecution).where(
                ETLExecution.ingestion_id == ingestion_id,
                ETLExecution.rules_version == RULES_VERSION,
                ETLExecution.status == "completed",
            )
        )
        if existing is not None:
            if on_finish is not None:
                on_finish(session, existing, None)
            return ExecutionView.model_validate(existing), False

        run = ETLExecution(
            id=uuid4(), ingestion_id=ingestion_id, rules_version=RULES_VERSION, status="processing"
        )
        session.add(run)
        session.flush()
        failure = None
        try:
            with session.begin_nested():
                outcomes = transform(extract_sales(session, ingestion_id))
                quality = profile(
                    outcomes,
                    input_validated_records=source.valid_records,
                    ingestion_rejected_records=source.rejected_records,
                    ingestion_total_records=source.total_records,
                )
                save_outcomes(session, run.id, ingestion_id, outcomes)
                run.quality = quality.model_dump(mode="json")
                run.status = "completed"
                run.finished_at = datetime.now(UTC)
        except Exception as error:
            failure = error
            logger.error("ETL processing failed", extra={"etl_run_id": str(run.id)})
            run.quality = None
            run.status = "failed"
            run.error_code = "etl_processing_failed"
            run.error_detail = "ETL processing failed. The ingestion may be retried."
            run.finished_at = datetime.now(UTC)
        if on_finish is not None:
            session.flush()
            on_finish(session, run, failure)
        return ExecutionView.model_validate(run), True
