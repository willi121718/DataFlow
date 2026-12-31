from collections.abc import Iterator
from decimal import Decimal
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import Select, func, select
from sqlalchemy.orm import Session, sessionmaker
from starlette.concurrency import run_in_threadpool

from dataflow.api import ErrorResponse

from .files import parse_csv, parse_excel, read_upload
from .models import IngestionRun, RejectedRecord, ValidatedRecord
from .records import SourceRecord
from .rest import fetch_api
from .service import RunView, SourceType, ingest

router = APIRouter(
    prefix="/api/v1/ingestions",
    tags=["Ingestion"],
    responses={422: {"model": ErrorResponse}, 503: {"model": ErrorResponse}},
)

UPLOAD_BODY = {
    "requestBody": {
        "required": True,
        "content": {
            "multipart/form-data": {
                "schema": {
                    "type": "object",
                    "required": ["file"],
                    "properties": {"file": {"type": "string", "format": "binary"}},
                }
            }
        },
    }
}
UPLOAD_ERRORS = {
    400: {"model": RunView},
    413: {"model": RunView},
    415: {"model": RunView},
    422: {"model": RunView},
    500: {"model": RunView},
}
MISSING_RUN = {404: {"model": ErrorResponse}}


class APISource(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source: str = Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$")


class RecordView(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    source_record: int
    transaction_id: str
    product: str
    quantity: int
    price: Decimal


class RejectionView(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    source_record: int
    original_payload: object
    error_code: str
    error_detail: str


class Page[Item](BaseModel):
    items: list[Item]
    offset: int
    limit: int
    total: int


def get_sessions(request: Request) -> sessionmaker[Session]:
    sessions = request.app.state.database_sessions
    if sessions is None:
        raise HTTPException(status_code=503)
    return sessions


def get_session(request: Request) -> Iterator[Session]:
    with get_sessions(request)() as session:
        yield session


Database = Annotated[Session, Depends(get_session)]
PageOffset = Annotated[int, Query(ge=0, le=2_147_483_647)]
PageLimit = Annotated[int, Query(ge=1, le=100)]


async def ingest_upload(request: Request, response: Response, source: SourceType) -> RunView:
    settings = request.app.state.settings

    async def load() -> list[SourceRecord]:
        data = await read_upload(request, settings.ingestion_max_upload_bytes)
        if source == "csv":
            return await run_in_threadpool(parse_csv, data, settings.ingestion_max_records)
        return await run_in_threadpool(
            parse_excel,
            data,
            settings.ingestion_max_records,
            settings.ingestion_excel_max_expanded_bytes,
        )

    run, response.status_code = await ingest(get_sessions(request), source, load)
    return run


@router.post("/csv", status_code=201, responses=UPLOAD_ERRORS, openapi_extra=UPLOAD_BODY)
async def upload_csv(request: Request, response: Response) -> RunView:
    return await ingest_upload(request, response, "csv")


@router.post("/excel", status_code=201, responses=UPLOAD_ERRORS, openapi_extra=UPLOAD_BODY)
async def upload_excel(request: Request, response: Response) -> RunView:
    return await ingest_upload(request, response, "excel")


@router.post(
    "/api",
    status_code=201,
    responses={
        404: {"model": RunView},
        413: {"model": RunView},
        422: {"model": RunView | ErrorResponse},
        500: {"model": RunView},
        502: {"model": RunView},
        504: {"model": RunView},
    },
)
async def ingest_api(body: APISource, request: Request, response: Response) -> RunView:
    async def load() -> list[SourceRecord]:
        return await fetch_api(request.app.state.settings, body.source)

    run, response.status_code = await ingest(get_sessions(request), "api", load, body.source)
    return run


def page[View: BaseModel](
    session: Session, statement: Select, model: type[View], offset: int, limit: int
) -> Page[View]:
    total = session.scalar(select(func.count()).select_from(statement.order_by(None).subquery()))
    items = session.scalars(statement.offset(offset).limit(limit)).all()
    return Page[View](
        items=[model.model_validate(item) for item in items],
        offset=offset,
        limit=limit,
        total=total or 0,
    )


def find_run(session: Session, ingestion_id: UUID) -> IngestionRun:
    run = session.get(IngestionRun, ingestion_id)
    if run is None:
        raise HTTPException(status_code=404)
    return run


@router.get("")
def list_runs(session: Database, offset: PageOffset = 0, limit: PageLimit = 50) -> Page[RunView]:
    statement = select(IngestionRun).order_by(
        IngestionRun.created_at.desc(), IngestionRun.id.desc()
    )
    return page(session, statement, RunView, offset, limit)


@router.get("/{ingestion_id}", responses=MISSING_RUN)
def get_run(ingestion_id: UUID, session: Database) -> RunView:
    return RunView.model_validate(find_run(session, ingestion_id))


@router.get("/{ingestion_id}/records", responses=MISSING_RUN)
def list_records(
    ingestion_id: UUID, session: Database, offset: PageOffset = 0, limit: PageLimit = 50
) -> Page[RecordView]:
    find_run(session, ingestion_id)
    statement = select(ValidatedRecord).where(ValidatedRecord.ingestion_id == ingestion_id)
    return page(
        session, statement.order_by(ValidatedRecord.source_record), RecordView, offset, limit
    )


@router.get("/{ingestion_id}/errors", responses=MISSING_RUN)
def list_errors(
    ingestion_id: UUID, session: Database, offset: PageOffset = 0, limit: PageLimit = 50
) -> Page[RejectionView]:
    find_run(session, ingestion_id)
    statement = select(RejectedRecord).where(RejectedRecord.ingestion_id == ingestion_id)
    return page(
        session, statement.order_by(RejectedRecord.source_record), RejectionView, offset, limit
    )
