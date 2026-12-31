from decimal import Decimal
from typing import Literal
from uuid import UUID

from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse
from pydantic import AliasPath, BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.orm import Session

from dataflow.api import ErrorDetail, ErrorResponse
from dataflow.ingestion.api import Database, Page, PageLimit, PageOffset, get_sessions, page

from .models import ETLExecution, SalesOutcome
from .quality import QualityReport
from .service import ETLProblem, ExecutionView, execute_run

RUNS_PATH = "/api/v1/etl/runs"
router = APIRouter(
    prefix=RUNS_PATH,
    tags=["ETL"],
    responses={
        422: {"model": ErrorResponse, "description": "Invalid request"},
        503: {"model": ErrorResponse, "description": "Database unavailable"},
    },
)
NOT_FOUND = {404: {"model": ErrorResponse, "description": "Execution not found"}}


class StartETL(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ingestion_id: UUID


class ProcessedSaleView(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    ingestion_id: UUID
    source_record: int
    transaction_id: str = Field(validation_alias=AliasPath("source", "transaction_id"))
    product: str = Field(validation_alias=AliasPath("source", "product"))
    quantity: int = Field(validation_alias=AliasPath("source", "quantity"))
    price: Decimal = Field(validation_alias=AliasPath("source", "price"))
    total_amount: Decimal


class IssueView(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    ingestion_id: UUID
    source_record: int
    canonical_source_record: int
    transaction_id: str = Field(validation_alias=AliasPath("source", "transaction_id"))
    kind: Literal["duplicate", "conflict"]


async def etl_error_response(_request: Request, error: ETLProblem) -> JSONResponse:
    headers = {"Location": f"{RUNS_PATH}/{error.run_id}"} if error.run_id is not None else None
    body = ErrorResponse(error=ErrorDetail(code=error.code, message=error.message))
    return JSONResponse(status_code=error.status, content=body.model_dump(), headers=headers)


def find_execution(session: Session, run_id: UUID) -> ETLExecution:
    run = session.get(ETLExecution, run_id)
    if run is None:
        raise ETLProblem(404, "etl_run_not_found", "The ETL execution was not found.")
    return run


@router.post(
    "",
    status_code=201,
    responses={
        200: {"model": ExecutionView, "description": "Existing successful result"},
        404: {"model": ErrorResponse, "description": "Ingestion not found"},
        409: {"model": ErrorResponse, "description": "Ingestion not completed or ETL in progress"},
        500: {
            "model": ErrorResponse,
            "description": "Processing failed; inspect the Location header",
        },
    },
)
def start_run(body: StartETL, request: Request, response: Response) -> ExecutionView:
    result, created = execute_run(get_sessions(request), body.ingestion_id)
    if result.status == "failed":
        raise ETLProblem(
            500,
            result.error_code or "etl_processing_failed",
            result.error_detail or "ETL processing failed.",
            result.id,
        )
    response.status_code = 201 if created else 200
    response.headers["Location"] = f"{RUNS_PATH}/{result.id}"
    return result


@router.get("")
def list_runs(
    session: Database, offset: PageOffset = 0, limit: PageLimit = 50
) -> Page[ExecutionView]:
    statement = select(ETLExecution).order_by(
        ETLExecution.created_at.desc(), ETLExecution.id.desc()
    )
    return page(session, statement, ExecutionView, offset, limit)


@router.get("/{run_id}", responses=NOT_FOUND)
def get_run(run_id: UUID, session: Database) -> ExecutionView:
    return ExecutionView.model_validate(find_execution(session, run_id))


@router.get("/{run_id}/records", responses=NOT_FOUND)
def list_records(
    run_id: UUID, session: Database, offset: PageOffset = 0, limit: PageLimit = 50
) -> Page[ProcessedSaleView]:
    find_execution(session, run_id)
    statement = select(SalesOutcome).where(
        SalesOutcome.run_id == run_id, SalesOutcome.kind == "processed"
    )
    return page(
        session, statement.order_by(SalesOutcome.source_record), ProcessedSaleView, offset, limit
    )


@router.get("/{run_id}/issues", responses=NOT_FOUND)
def list_issues(
    run_id: UUID, session: Database, offset: PageOffset = 0, limit: PageLimit = 50
) -> Page[IssueView]:
    find_execution(session, run_id)
    statement = select(SalesOutcome).where(
        SalesOutcome.run_id == run_id, SalesOutcome.kind != "processed"
    )
    return page(session, statement.order_by(SalesOutcome.source_record), IssueView, offset, limit)


@router.get(
    "/{run_id}/quality",
    responses={
        **NOT_FOUND,
        409: {"model": ErrorResponse, "description": "Quality report unavailable"},
    },
)
def get_quality(run_id: UUID, session: Database) -> QualityReport:
    run = find_execution(session, run_id)
    if run.quality is None:
        raise ETLProblem(409, "quality_unavailable", "Quality requires a completed ETL execution.")
    return QualityReport.model_validate(run.quality)
