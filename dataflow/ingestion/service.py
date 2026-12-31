import logging
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, field_serializer
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker
from starlette.concurrency import run_in_threadpool

from dataflow.database import transient_database_error

from .models import Dataset, IngestionRun, RejectedRecord, ValidatedRecord
from .records import DatasetError, SourceRecord, ValidationResult, validate_records

logger = logging.getLogger(__name__)
type SourceType = Literal["csv", "excel", "api"]


class RunView(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    dataset_id: UUID
    source_type: SourceType
    source_name: str | None
    status: Literal["processing", "completed", "failed"]
    total_records: int | None
    valid_records: int
    rejected_records: int
    error_code: str | None
    error_detail: str | None
    created_at: datetime
    finished_at: datetime | None

    @field_serializer("created_at", "finished_at", when_used="json")
    def serialize_utc(self, value: datetime | None) -> datetime | None:
        return value.astimezone(UTC) if value is not None else None


def start_run(
    sessions: sessionmaker[Session],
    source: SourceType,
    name: str | None,
    on_start: Callable[[Session, UUID], None] | None = None,
) -> UUID:
    run_id = uuid4()
    with sessions.begin() as session:
        session.add(
            IngestionRun(
                id=run_id,
                dataset=Dataset(id=uuid4(), source_type=source, source_name=name),
                status="processing",
                valid_records=0,
                rejected_records=0,
            )
        )
        if on_start is not None:
            session.flush()
            on_start(session, run_id)
    return run_id


def get_processing_run(session: Session, run_id: UUID) -> IngestionRun:
    run = session.get(IngestionRun, run_id, with_for_update={"of": IngestionRun})
    if run is None or run.status != "processing":
        raise RuntimeError("Expected an ingestion run in processing state.")
    return run


def save_result(sessions: sessionmaker[Session], run_id: UUID, result: ValidationResult) -> RunView:
    with sessions.begin() as session:
        run = get_processing_run(session, run_id)
        session.add_all(
            ValidatedRecord(
                ingestion_id=run_id, source_record=row.number, **row.transaction.model_dump()
            )
            for row in result.valid
        )
        session.add_all(
            RejectedRecord(
                ingestion_id=run_id,
                source_record=row.number,
                original_payload=row.payload,
                error_code=row.code,
                error_detail=row.detail,
            )
            for row in result.rejected
        )
        run.status = "completed"
        run.total_records = result.total
        run.valid_records = len(result.valid)
        run.rejected_records = len(result.rejected)
        run.finished_at = datetime.now(UTC)
        return RunView.model_validate(run)


def mark_failed(session: Session, run_id: UUID, failure: DatasetError) -> IngestionRun:
    run = get_processing_run(session, run_id)
    run.status = "failed"
    run.error_code = failure.code
    run.error_detail = failure.detail
    run.finished_at = datetime.now(UTC)
    return run


def save_failure(
    sessions: sessionmaker[Session],
    run_id: UUID,
    failure: DatasetError,
    on_failure: Callable[[Session, DatasetError], None] | None = None,
) -> RunView:
    with sessions.begin() as session:
        run = mark_failed(session, run_id, failure)
        if on_failure is not None:
            on_failure(session, failure)
        return RunView.model_validate(run)


async def ingest(
    sessions: sessionmaker[Session],
    source: SourceType,
    load: Callable[[], Awaitable[list[SourceRecord]]],
    name: str | None = None,
    *,
    on_start: Callable[[Session, UUID], None] | None = None,
    on_failure: Callable[[Session, DatasetError], None] | None = None,
) -> tuple[RunView, int]:
    run_id = await run_in_threadpool(start_run, sessions, source, name, on_start)
    try:
        records = await load()
        result = await run_in_threadpool(validate_records, records)
        return await run_in_threadpool(save_result, sessions, run_id, result), 201
    except DatasetError as error:
        failure = error
    except SQLAlchemyError as error:
        logger.error("Could not persist ingestion results", extra={"ingestion_id": str(run_id)})
        failure = DatasetError(
            "persistence_failed",
            "The ingestion results could not be saved.",
            500,
            retryable=transient_database_error(error),
        )
    except Exception:
        logger.error("Ingestion processing failed", extra={"ingestion_id": str(run_id)})
        failure = DatasetError("ingestion_failed", "The ingestion could not be processed.", 500)
    return await run_in_threadpool(
        save_failure, sessions, run_id, failure, on_failure
    ), failure.status
