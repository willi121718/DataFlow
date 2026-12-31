import pytest

from dataflow.config import Settings
from dataflow.main import create_app


@pytest.mark.anyio
async def test_automation_and_analytics_openapi(api_client) -> None:
    async with api_client(create_app(Settings(database_url=None, _env_file=None))) as client:
        paths = (await client.get("/openapi.json")).json()["paths"]

    assert {"get", "post"} <= paths["/api/v1/jobs"].keys()
    assert {"get", "patch"} <= paths["/api/v1/jobs/{job_id}"].keys()
    assert "post" in paths["/api/v1/jobs/{job_id}/run"]
    assert "get" in paths["/api/v1/jobs/{job_id}/executions"]
    assert "get" in paths["/api/v1/job-executions/{execution_id}"]
    assert "post" in paths["/api/v1/job-executions/{execution_id}/retry"]
    for suffix in ("summary", "products", "quality", "export"):
        assert "get" in paths[f"/api/v1/analytics/{{etl_run_id}}/{suffix}"]
