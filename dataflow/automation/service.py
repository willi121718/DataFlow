import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker
from starlette.concurrency import run_in_threadpool

from dataflow.config import Settings
from dataflow.database import transient_database_error
from dataflow.etl.models import ETLExecution
from dataflow.etl.service import ETLProblem, execute_run
from dataflow.ingestion.models import IngestionRun
from dataflow.ingestion.records import DatasetError
from dataflow.ingestion.rest import allowed_source, fetch_api
from dataflow.ingestion.service import ingest, mark_failed

from .locking import automation_lock
from .models import Attempt, Job, PipelineExecution
from .schemas import ExecutionView, JobCreate, JobPatch, JobProblem, JobView, TriggerType

logger = logging.getLogger(__name__)
ACTIVE = ("running", "retry_wait")


@dataclass(frozen=True)
class Failure:
    code: str
    detail: str
    retryable: bool


INTERRUPTED = Failure("execution_interrupted", "The previous attempt was interrupted.", True)


def get_job(session: Session, job_id: UUID) -> Job:
    job = session.get(Job, job_id)
    if job is None:
        raise JobProblem(404, "job_not_found", "The automation job was not found.")
    return job


def get_execution(session: Session, execution_id: UUID) -> PipelineExecution:
    execution = session.get(PipelineExecution, execution_id)
    if execution is None:
        raise JobProblem(404, "execution_not_found", "The pipeline execution was not found.")
    return execution


def owned_attempt(
    session: Session, execution_id: UUID, number: int
) -> tuple[PipelineExecution, Attempt]:
    execution = session.get(PipelineExecution, execution_id, with_for_update=True)
    attempt = session.get(Attempt, (execution_id, number))
    if (
        execution is None
        or attempt is None
        or execution.attempt_count != number
        or execution.status != "running"
        or attempt.status != "running"
    ):
        raise JobProblem(409, "attempt_superseded", "This attempt is no longer active.")
    return execution, attempt


def validate_interval(settings: Settings, seconds: int) -> None:
    if seconds < settings.automation_min_interval_seconds:
        raise JobProblem(422, "interval_too_short", "The interval is below the configured minimum.")


def create_job(sessions: sessionmaker[Session], settings: Settings, body: JobCreate) -> JobView:
    validate_interval(settings, body.interval_seconds)
    with sessions.begin() as session:
        if body.pipeline_type == "existing_etl":
            source = (
                session.get(IngestionRun, body.source_ingestion_id)
                if body.source_ingestion_id
                else None
            )
            if source is None or source.status != "completed" or body.source_name is not None:
                raise JobProblem(
                    422, "invalid_ingestion_source", "Select a completed ingestion only."
                )
        else:
            if body.source_name is None or body.source_ingestion_id is not None:
                raise JobProblem(
                    422, "invalid_rest_source", "Select a configured source name only."
                )
            try:
                allowed_source(settings, body.source_name)
            except DatasetError:
                raise JobProblem(
                    422, "invalid_rest_source", "Select an allowed REST source."
                ) from None

        job = Job(id=uuid4(), **body.model_dump())
        session.add(job)
        session.flush()
        return JobView.model_validate(job)


def update_job(
    sessions: sessionmaker[Session], settings: Settings, job_id: UUID, body: JobPatch
) -> JobView:
    values = body.model_dump(exclude_unset=True)
    if body.interval_seconds is not None:
        validate_interval(settings, body.interval_seconds)
    with sessions.begin() as session:
        job = get_job(session, job_id)
        for key, value in values.items():
            setattr(job, key, value)
        if values:
            job.updated_at = datetime.now(UTC)
        return JobView.model_validate(job)


def record_failure(attempt: Attempt, failure: Failure) -> None:
    attempt.error_code = failure.code
    attempt.error_detail = failure.detail
    attempt.retryable = failure.retryable


def attempt_failure(attempt: Attempt) -> Failure:
    return Failure(
        attempt.error_code or "pipeline_failed",
        attempt.error_detail or "The pipeline stage failed.",
        attempt.retryable,
    )


def finish(
    execution: PipelineExecution, attempt: Attempt, failure: Failure | None, settings: Settings
) -> None:
    now = datetime.now(UTC)
    attempt.finished_at = now
    execution.next_attempt_at = None
    if failure is None:
        attempt.status = execution.status = "completed"
        execution.finished_at = now
        return

    attempt.status = "failed"
    record_failure(attempt, failure)
    execution.error_code = failure.code
    execution.error_detail = failure.detail
    execution.retryable = failure.retryable
    if failure.retryable and execution.attempt_count < execution.max_attempts:
        delay = min(
            settings.automation_retry_max_seconds,
            settings.automation_retry_base_seconds * 2 ** (attempt.number - 1),
        )
        execution.status = "retry_wait"
        execution.next_attempt_at = now + timedelta(seconds=delay)
    else:
        execution.status = "failed"
        execution.finished_at = now


def close_incomplete_ingestion(
    session: Session, job: Job | JobView, attempt: Attempt, failure: Failure
) -> None:
    if job.pipeline_type != "rest_etl" or attempt.ingestion_id is None:
        return
    source = session.get(IngestionRun, attempt.ingestion_id, with_for_update={"of": IngestionRun})
    if source is not None and source.status == "processing":
        mark_failed(session, source.id, DatasetError(failure.code, failure.detail))


def recover(session: Session, execution: PipelineExecution, job: Job, settings: Settings) -> None:
    if execution.status != "running" or not execution.attempt_count:
        return
    attempt = session.get(Attempt, (execution.id, execution.attempt_count))
    result = (
        session.get(ETLExecution, attempt.etl_execution_id) if attempt.etl_execution_id else None
    )
    if result is not None and result.status == "completed":
        finish(execution, attempt, None, settings)
        return
    failure = attempt_failure(attempt) if attempt.error_code else INTERRUPTED
    close_incomplete_ingestion(session, job, attempt, failure)
    finish(execution, attempt, failure, settings)


def prepare(
    sessions: sessionmaker[Session],
    settings: Settings,
    job_id: UUID,
    trigger: TriggerType,
    retry_of: UUID | None,
) -> tuple[JobView, ExecutionView, bool]:
    with sessions.begin() as session:
        job = get_job(session, job_id)
        if trigger == "scheduled" and not job.enabled:
            raise JobProblem(409, "job_disabled", "The job is disabled.")
        view = JobView.model_validate(job)
        source_id = job.source_ingestion_id
        if retry_of is not None:
            previous = get_execution(session, retry_of)
            if previous.job_id != job_id or previous.status != "failed" or not previous.retryable:
                raise JobProblem(409, "retry_not_allowed", "Select a failed transient execution.")
            successor = session.scalar(
                select(PipelineExecution)
                .where(PipelineExecution.retry_of_id == retry_of)
                .with_for_update()
            )
            if successor is not None:
                recover(session, successor, job, settings)
                return view, ExecutionView.model_validate(successor), False
            source_id = previous.ingestion_id

        active = session.scalar(
            select(PipelineExecution)
            .where(PipelineExecution.job_id == job_id, PipelineExecution.status.in_(ACTIVE))
            .with_for_update()
        )
        if active is not None:
            if retry_of is not None:
                raise JobProblem(
                    409, "job_in_progress", "Another execution is active for this job."
                )
            recover(session, active, job, settings)
            return view, ExecutionView.model_validate(active), False

        execution = PipelineExecution(
            id=uuid4(),
            job_id=job.id,
            retry_of_id=retry_of,
            trigger_type=trigger,
            status="running",
            ingestion_id=source_id,
            attempt_count=0,
            max_attempts=settings.automation_max_attempts,
            retryable=False,
        )
        session.add(execution)
        session.flush()
        return view, ExecutionView.model_validate(execution), True


def begin_attempt(sessions: sessionmaker[Session], execution_id: UUID) -> int:
    with sessions.begin() as session:
        execution = get_execution(session, execution_id)
        execution.attempt_count += 1
        execution.status = "running"
        execution.etl_execution_id = execution.next_attempt_at = None
        execution.error_code = execution.error_detail = None
        execution.retryable = False
        session.add(
            Attempt(
                execution_id=execution.id,
                number=execution.attempt_count,
                status="running",
                retryable=False,
            )
        )
        return execution.attempt_count


async def run_stages(
    sessions: sessionmaker[Session],
    settings: Settings,
    job: JobView,
    execution: ExecutionView,
    number: int,
) -> Failure | None:
    def attach_ingestion(session: Session, ingestion_id: UUID) -> None:
        current, attempt = owned_attempt(session, execution.id, number)
        current.ingestion_id = attempt.ingestion_id = ingestion_id

    def ingestion_failed(session: Session, error: DatasetError) -> None:
        _, attempt = owned_attempt(session, execution.id, number)
        record_failure(attempt, Failure(error.code, error.detail, error.retryable))

    def attach_etl(session: Session, result: ETLExecution, error: Exception | None) -> None:
        current, attempt = owned_attempt(session, execution.id, number)
        current.etl_execution_id = attempt.etl_execution_id = result.id
        if error is not None:
            record_failure(
                attempt,
                Failure(
                    "etl_processing_failed",
                    "The ETL stage did not complete.",
                    transient_database_error(error),
                ),
            )

    try:
        with sessions.begin() as session:
            source = (
                session.get(IngestionRun, execution.ingestion_id)
                if execution.ingestion_id
                else None
            )
            ingestion_id = (
                source.id if source is not None and source.status == "completed" else None
            )
            if ingestion_id is not None:
                attach_ingestion(session, ingestion_id)
        if ingestion_id is None:
            if job.pipeline_type != "rest_etl" or job.source_name is None:
                return Failure(
                    "invalid_ingestion_source", "The source ingestion is unavailable.", False
                )

            async def load():
                return await fetch_api(settings, job.source_name)

            source, _ = await ingest(
                sessions,
                "api",
                load,
                job.source_name,
                on_start=attach_ingestion,
                on_failure=ingestion_failed,
            )
            if source.status != "completed":
                with sessions() as session:
                    return attempt_failure(owned_attempt(session, execution.id, number)[1])
            ingestion_id = source.id

        result, _ = await run_in_threadpool(
            execute_run, sessions, ingestion_id, on_finish=attach_etl
        )
        if result.status == "completed":
            return None
        with sessions() as session:
            return attempt_failure(owned_attempt(session, execution.id, number)[1])
    except JobProblem:
        raise
    except ETLProblem as error:
        return Failure(error.code, error.message, error.code == "etl_in_progress")
    except SQLAlchemyError as error:
        return Failure(
            "pipeline_database_error",
            "A pipeline database operation failed.",
            transient_database_error(error),
        )
    except Exception:
        logger.error("Pipeline stage failed", extra={"execution_id": str(execution.id)})
        return Failure("pipeline_error", "A pipeline stage failed.", False)


async def run_job(
    sessions: sessionmaker[Session],
    settings: Settings,
    job_id: UUID,
    trigger: TriggerType = "manual",
    *,
    retry_of: UUID | None = None,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> tuple[ExecutionView, bool]:
    with automation_lock(sessions, f"job:{job_id}") as lock:
        if lock is None:
            raise JobProblem(409, "job_in_progress", "This job already has an active trigger.")
        job, execution, created = prepare(sessions, settings, job_id, trigger, retry_of)
        while execution.status in ACTIVE:
            if execution.next_attempt_at is not None:
                await sleep(max(0, (execution.next_attempt_at - datetime.now(UTC)).total_seconds()))
            number = begin_attempt(sessions, execution.id)
            failure = await run_stages(sessions, settings, job, execution, number)
            with sessions.begin() as session:
                row, attempt = owned_attempt(session, execution.id, number)
                if failure is not None:
                    close_incomplete_ingestion(session, job, attempt, failure)
                finish(row, attempt, failure, settings)
                execution = ExecutionView.model_validate(row)
        return execution, created
