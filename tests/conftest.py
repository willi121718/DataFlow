from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
def api_client() -> Callable[[FastAPI], AbstractAsyncContextManager[AsyncClient]]:
    @asynccontextmanager
    async def connect(app: FastAPI) -> AsyncIterator[AsyncClient]:
        async with app.router.lifespan_context(app):
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                yield client

    return connect
