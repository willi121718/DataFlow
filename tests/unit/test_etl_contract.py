import pytest

from dataflow.config import Settings
from dataflow.main import create_app


@pytest.mark.anyio
async def test_etl_routes_are_in_openapi(api_client) -> None:
    app = create_app(Settings(database_url=None, _env_file=None))
    async with api_client(app) as client:
        paths = (await client.get("/openapi.json")).json()["paths"]

    base = "/api/v1/etl/runs"
    assert {"post", "get"} <= paths[base].keys()
    for suffix in ("", "/records", "/issues", "/quality"):
        assert "get" in paths[f"{base}/{{run_id}}{suffix}"]
    assert {"200", "201", "404", "409", "422", "500", "503"} <= set(
        paths[base]["post"]["responses"]
    )
