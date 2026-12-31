import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.requests import Request
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import sessionmaker
from starlette.exceptions import HTTPException as StarletteHTTPException

from .analytics.api import router as analytics_router
from .api import http_error_response, router, validation_error_response
from .automation.api import job_error_response
from .automation.api import router as automation_router
from .automation.schemas import JobProblem
from .config import Settings
from .database import create_database_engine
from .etl.api import etl_error_response
from .etl.api import router as etl_router
from .etl.service import ETLProblem
from .ingestion.api import router as ingestion_router

logger = logging.getLogger(__name__)


async def database_error_response(request: Request, _error: SQLAlchemyError) -> JSONResponse:
    logger.warning("A database operation failed")
    return await http_error_response(request, StarletteHTTPException(status_code=503))


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings if settings is not None else Settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        database_url = app.state.settings.database_url
        engine = create_database_engine(database_url) if database_url is not None else None
        app.state.database_sessions = sessionmaker(engine) if engine is not None else None
        try:
            logger.info("Application started")
            yield
        finally:
            app.state.database_sessions = None
            if engine is not None:
                engine.dispose()
            logger.info("Application stopped")

    app = FastAPI(title=settings.app_name, version=settings.app_version, lifespan=lifespan)
    app.state.settings = settings
    app.state.database_sessions = None
    app.add_exception_handler(StarletteHTTPException, http_error_response)
    app.add_exception_handler(RequestValidationError, validation_error_response)
    app.add_exception_handler(SQLAlchemyError, database_error_response)
    app.add_exception_handler(ETLProblem, etl_error_response)
    app.add_exception_handler(JobProblem, job_error_response)
    app.include_router(router)
    app.include_router(ingestion_router)
    app.include_router(etl_router)
    app.include_router(automation_router)
    app.include_router(analytics_router)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    return app
