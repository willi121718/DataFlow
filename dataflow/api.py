import logging
from typing import Literal

from fastapi import APIRouter, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from sqlalchemy.exc import SQLAlchemyError
from starlette.exceptions import HTTPException as StarletteHTTPException

from .database import check_database

router = APIRouter()
logger = logging.getLogger(__name__)

ERRORS = {
    404: ("not_found", "Resource not found."),
    405: ("method_not_allowed", "Method not allowed."),
    422: ("invalid_request", "Request validation failed."),
    503: ("database_unavailable", "Database is unavailable."),
}


class HealthResponse(BaseModel):
    status: Literal["alive", "ready"]


class InfoResponse(BaseModel):
    name: str
    version: str


class ErrorDetail(BaseModel):
    code: str
    message: str


class ErrorResponse(BaseModel):
    error: ErrorDetail


async def http_error_response(_request: Request, error: StarletteHTTPException) -> JSONResponse:
    code, message = ERRORS.get(error.status_code, ("http_error", "Request could not be completed."))
    return JSONResponse(
        status_code=error.status_code,
        content={"error": {"code": code, "message": message}},
        headers=error.headers,
    )


async def validation_error_response(
    request: Request, _error: RequestValidationError
) -> JSONResponse:
    return await http_error_response(request, StarletteHTTPException(status_code=422))


@router.get("/health/live", tags=["Health"])
def liveness() -> HealthResponse:
    return HealthResponse(status="alive")


@router.get("/health/ready", tags=["Health"], responses={503: {"model": ErrorResponse}})
def readiness(request: Request) -> HealthResponse:
    sessions = request.app.state.database_sessions
    if sessions is None:
        raise HTTPException(status_code=503)

    try:
        check_database(sessions)
    except SQLAlchemyError:
        logger.warning("Database readiness check failed")
        raise HTTPException(status_code=503) from None
    return HealthResponse(status="ready")


@router.get("/api/v1/info", tags=["Application"])
def application_info(request: Request) -> InfoResponse:
    settings = request.app.state.settings
    return InfoResponse(name=settings.app_name, version=settings.app_version)
