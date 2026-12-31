from unittest.mock import Mock

import pytest
from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError
from sqlalchemy.pool import StaticPool

from dataflow.config import Settings
from dataflow.main import create_app

pytestmark = pytest.mark.anyio


@pytest.fixture
def settings() -> Settings:
    return Settings(
        app_name="DataFlow Test", app_version="1.2.3", database_url=None, _env_file=None
    )


async def test_app_exposes_openapi_and_swagger(settings: Settings, api_client) -> None:
    async with api_client(create_app(settings)) as client:
        response = await client.get("/openapi.json")
        assert response.status_code == 200
        spec = response.json()
        assert spec["info"] == {"title": "DataFlow Test", "version": "1.2.3"}
        assert {"/health/live", "/health/ready", "/api/v1/info"} <= set(spec["paths"])
        assert set(spec["paths"]["/health/ready"]["get"]["responses"]) == {"200", "503"}
        assert "Swagger UI" in (await client.get("/docs")).text


async def test_live_does_not_check_the_database(
    settings: Settings, monkeypatch: pytest.MonkeyPatch, api_client
) -> None:
    probe = Mock(side_effect=AssertionError("liveness tried to use the database"))
    monkeypatch.setattr("dataflow.api.check_database", probe)
    app = create_app(settings)
    async with api_client(app) as client:
        app.state.database_sessions = Mock()
        response = await client.get("/health/live")
        assert response.status_code == 200
        assert response.json() == {"status": "alive"}
        probe.assert_not_called()


async def test_ready_without_a_database_url(settings: Settings, api_client) -> None:
    async with api_client(create_app(settings)) as client:
        response = await client.get("/health/ready")
        assert response.status_code == 503
        assert response.json() == {
            "error": {"code": "database_unavailable", "message": "Database is unavailable."}
        }


async def test_ready_runs_a_query_and_lifespan_disposes_engine(
    monkeypatch: pytest.MonkeyPatch, api_client
) -> None:
    engine = create_engine(
        "sqlite+pysqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False}
    )
    dispose = Mock(wraps=engine.dispose)
    monkeypatch.setattr(engine, "dispose", dispose)
    monkeypatch.setattr("dataflow.main.create_database_engine", Mock(return_value=engine))
    settings = Settings(
        database_url="postgresql+psycopg://test-role@localhost/test-db", _env_file=None
    )

    async with api_client(create_app(settings)) as client:
        response = await client.get("/health/ready")
        assert response.status_code == 200
        assert response.json() == {"status": "ready"}
        dispose.assert_not_called()
    dispose.assert_called_once_with()


async def test_ready_failure_does_not_expose_database_error(
    settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    api_client,
) -> None:
    canary = "synthetic-db-error-for-test"
    probe = Mock(side_effect=OperationalError("SELECT 1", {}, RuntimeError(canary)))
    monkeypatch.setattr("dataflow.api.check_database", probe)

    app = create_app(settings)
    async with api_client(app) as client:
        app.state.database_sessions = Mock()
        response = await client.get("/health/ready")

    assert response.status_code == 503
    assert response.json() == {
        "error": {"code": "database_unavailable", "message": "Database is unavailable."}
    }
    assert "Database readiness check failed" in caplog.text
    assert canary not in response.text
    assert canary not in caplog.text


async def test_info_uses_the_configured_name_and_version(settings: Settings, api_client) -> None:
    async with api_client(create_app(settings)) as client:
        response = await client.get("/api/v1/info")
        assert response.status_code == 200
        assert response.json() == {"name": "DataFlow Test", "version": "1.2.3"}


async def test_http_errors_have_consistent_structure(settings: Settings, api_client) -> None:
    async with api_client(create_app(settings)) as client:
        missing = await client.get("/missing")
        assert missing.status_code == 404
        assert missing.json() == {"error": {"code": "not_found", "message": "Resource not found."}}

        method = await client.post("/health/live")
        assert method.status_code == 405
        assert "GET" in {entry.strip() for entry in method.headers["Allow"].split(",")}
        assert method.json()["error"]["code"] == "method_not_allowed"
