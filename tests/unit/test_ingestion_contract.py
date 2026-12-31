import pytest

from dataflow.config import Settings
from dataflow.main import create_app


@pytest.mark.anyio
async def test_ingestion_contract_is_in_openapi(api_client) -> None:
    base = "/api/v1/ingestions"
    app = create_app(Settings(database_url=None, _env_file=None))
    async with api_client(app) as client:
        paths = (await client.get("/openapi.json")).json()["paths"]
    for suffix in ("csv", "excel", "api"):
        assert "post" in paths[f"{base}/{suffix}"]
    for suffix in ("", "/{ingestion_id}", "/{ingestion_id}/records", "/{ingestion_id}/errors"):
        assert "get" in paths[f"{base}{suffix}"]
    assert "multipart/form-data" in paths[f"{base}/csv"]["post"]["requestBody"]["content"]
    api_errors = paths[f"{base}/api"]["post"]["responses"]
    schema = api_errors["422"]["content"]["application/json"]["schema"]
    assert {item["$ref"].rsplit("/", 1)[1] for item in schema["anyOf"]} == {
        "RunView",
        "ErrorResponse",
    }
    assert "503" in api_errors
