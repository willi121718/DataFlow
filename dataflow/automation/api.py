from uuid import UUID

from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse
from sqlalchemy import select

from dataflow.api import ErrorResponse
from dataflow.ingestion.api import Database, Page, PageLimit, PageOffset, get_sessions, page

from .models import Attempt, Job, PipelineExecution
from .schemas import (
    AttemptView,
    ExecutionDetail,
    ExecutionView,
    JobCreate,
    JobPatch,
    JobProblem,
    JobView,
)
from .service import create_job, get_execution, get_job, run_job, update_job

router = APIRouter(
    prefix="/api/v1",
    tags=["Automation"],
    responses={code: {"model": ErrorResponse} for code in (404, 409, 422, 503)},
)


async def job_error_response(_request: Request, error: JobProblem) -> JSONResponse:
    return JSONResponse(
        status_code=error.status,
        content={"error": {"code": error.code, "message": error.detail}},
    )


@router.post("/jobs", status_code=201)
def add_job(body: JobCreate, request: Request) -> JobView:
    return create_job(get_sessions(request), request.app.state.settings, body)


@router.get("/jobs")
def jobs(session: Database, offset: PageOffset = 0, limit: PageLimit = 50) -> Page[JobView]:
    return page(
        session, select(Job).order_by(Job.created_at.desc(), Job.id.desc()), JobView, offset, limit
    )


@router.get("/jobs/{job_id}")
def job_detail(job_id: UUID, session: Database) -> JobView:
    return JobView.model_validate(get_job(session, job_id))


@router.patch("/jobs/{job_id}")
def patch_job(job_id: UUID, body: JobPatch, request: Request) -> JobView:
    return update_job(get_sessions(request), request.app.state.settings, job_id, body)


@router.post("/jobs/{job_id}/run", status_code=201, responses={200: {"model": ExecutionView}})
async def trigger(job_id: UUID, request: Request, response: Response) -> ExecutionView:
    result, created = await run_job(get_sessions(request), request.app.state.settings, job_id)
    response.status_code = 201 if created else 200
    response.headers["Location"] = f"/api/v1/job-executions/{result.id}"
    return result


@router.get("/jobs/{job_id}/executions")
def job_history(
    job_id: UUID,
    session: Database,
    offset: PageOffset = 0,
    limit: PageLimit = 50,
) -> Page[ExecutionView]:
    get_job(session, job_id)
    statement = (
        select(PipelineExecution)
        .where(PipelineExecution.job_id == job_id)
        .order_by(PipelineExecution.started_at.desc(), PipelineExecution.id.desc())
    )
    return page(session, statement, ExecutionView, offset, limit)


@router.get("/job-executions/{execution_id}")
def execution_detail(execution_id: UUID, session: Database) -> ExecutionDetail:
    result = ExecutionView.model_validate(get_execution(session, execution_id))
    attempts = session.scalars(
        select(Attempt).where(Attempt.execution_id == execution_id).order_by(Attempt.number)
    ).all()
    return ExecutionDetail(
        **result.model_dump(), attempts=[AttemptView.model_validate(a) for a in attempts]
    )


@router.post(
    "/job-executions/{execution_id}/retry",
    status_code=201,
    responses={200: {"model": ExecutionView}},
)
async def retry(execution_id: UUID, request: Request, response: Response) -> ExecutionView:
    sessions = get_sessions(request)
    with sessions() as session:
        job_id = get_execution(session, execution_id).job_id
    result, created = await run_job(
        sessions,
        request.app.state.settings,
        job_id,
        retry_of=execution_id,
    )
    response.status_code = 201 if created else 200
    response.headers["Location"] = f"/api/v1/job-executions/{result.id}"
    return result
