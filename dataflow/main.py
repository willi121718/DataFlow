import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from sqlalchemy.orm import sessionmaker
from starlette.exceptions import HTTPException as StarletteHTTPException

from .api import http_error_response, router, validation_error_response
from .config import Settings
from .database import create_database_engine

logger = logging.getLogger(__name__)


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
    app.include_router(router)
    return app
