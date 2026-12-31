import asyncio
from decimal import Decimal
from pathlib import Path

import pytest
from alembic import command
from alembic.migration import MigrationContext
from psycopg.errors import SerializationFailure
from sqlalchemy import func, inspect, select, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker

from dataflow.automation import service
from dataflow.automation.locking import automation_lock
from dataflow.automation.models import Attempt, Job, PipelineExecution
from dataflow.automation.schemas import JobCreate
from dataflow.config import Settings
from dataflow.etl import service as etl_service
from dataflow.etl.models import ETLExecution, SalesOutcome
from dataflow.etl.service import ETLProblem, execute_run
from dataflow.ingestion import service as ingestion_service
from dataflow.ingestion.files import parse_csv
from dataflow.ingestion.models import IngestionRun
from dataflow.ingestion.records import DatasetError, validate_records
from dataflow.ingestion.rest import parse_json
from dataflow.ingestion.service import save_result, start_run
from dataflow.main import create_app

pytestmark = pytest.mark.integration
SAMPLE = Path(__file__).resolve().parents[2] / "samples" / "wp03" / "sales.csv"
JSON_SALES = b'[{"transaction_id":"0007","product":"Kopi","quantity":2,"price":0.10}]'
JOBS = "/api/v1/jobs"


@pytest.fixture
def sessions(isolated_schema):
    connection, config, _ = isolated_schema
    command.upgrade(config, "head")
    return sessionmaker(connection, join_transaction_mode="create_savepoint")


def settings(**overrides):
    values = {
        "database_url": None,
        "ingestion_api_sources": {"sales": "http://127.0.0.1:9500/sales.json"},
        "ingestion_allow_loopback_sources": True,
        "automation_retry_base_seconds": 0,
        "_env_file": None,
    }
    return Settings(**(values | overrides))


def seed(sessions, sales=None):
    ingestion_id = start_run(sessions, "csv", None)
    save_result(
        sessions, ingestion_id, validate_records(parse_csv(sales or SAMPLE.read_bytes(), 100))
    )
    return ingestion_id


def rest_job(sessions, config):
    return service.create_job(
        sessions,
        config,
        JobCreate(
            name="REST Sales", pipeline_type="rest_etl", interval_seconds=60, source_name="sales"
        ),
    )


def test_scheduler_leadership_is_exclusive_between_connections(sessions):
    with automation_lock(sessions, "scheduler-test") as first:
        assert first is not None
        with automation_lock(sessions, "scheduler-test") as second:
            assert second is None
    with automation_lock(sessions, "scheduler-test") as recovered:
        assert recovered is not None


def test_registered_jobs_restore_only_enabled_schedules(sessions):
    from dataflow.automation.scheduler import scheduled_jobs

    enabled = rest_job(sessions, settings())
    disabled = rest_job(sessions, settings())
    with sessions.begin() as session:
        session.get(Job, disabled.id).enabled = False
    _, execution, _ = service.prepare(sessions, settings(), enabled.id, "scheduled", None)
    assert execution.status == "running"
    assert scheduled_jobs(sessions, 60) == {enabled.id: (60, True)}


def test_migration_round_trip_keeps_previous_schema(isolated_schema):
    connection, config, schema = isolated_schema
    command.upgrade(config, "wp03_0001")
    before = set(inspect(connection).get_table_names(schema=schema))
    command.upgrade(config, "wp04_0001")
    assert MigrationContext.configure(connection).get_current_heads() == ("wp04_0001",)
    assert set(inspect(connection).get_table_names(schema=schema)) - before == {
        "automation_jobs",
        "pipeline_executions",
        "pipeline_attempts",
    }
    command.check(config)
    assert connection.scalar(text("SELECT current_schema()")) == schema
    command.downgrade(config, "wp03_0001")
    assert MigrationContext.configure(connection).get_current_heads() == ("wp03_0001",)
    assert set(inspect(connection).get_table_names(schema=schema)) == before


@pytest.mark.anyio
async def test_job_api_analytics_and_pagination(sessions, api_client):
    ingestion_id = seed(sessions)
    app = create_app(settings())
    async with api_client(app) as client:
        app.state.database_sessions = sessions
        create = {
            "name": "Sales",
            "pipeline_type": "existing_etl",
            "interval_seconds": 60,
            "source_ingestion_id": str(ingestion_id),
        }
        assert (await client.post(JOBS, json=create | {"interval_seconds": 1})).status_code == 422
        created = await client.post(JOBS, json=create)
        assert created.status_code == 201
        job_id = created.json()["id"]
        path = f"{JOBS}/{job_id}"
        assert (await client.get(path)).json() == created.json()
        assert (await client.patch(path, json={"enabled": False, "interval_seconds": 120})).json()[
            "enabled"
        ] is False
        assert (await client.get(JOBS, params={"limit": 1})).json()["total"] == 1
        triggered = await client.post(f"{path}/run")
        assert triggered.status_code == 201
        execution = triggered.json()
        assert execution["status"] == "completed" and execution["attempt_count"] == 1
        assert execution["ingestion_id"] == str(ingestion_id)
        detail = (await client.get(triggered.headers["Location"])).json()
        assert detail["attempts"][0]["etl_execution_id"] == execution["etl_execution_id"]
        assert (await client.get(f"{path}/executions", params={"offset": 1})).json()["items"] == []

        reports = f"/api/v1/analytics/{execution['etl_execution_id']}"
        summary = (await client.get(f"{reports}/summary")).json()
        assert (
            summary["total_revenue"],
            summary["total_quantity"],
            summary["transaction_count"],
            summary["unique_products"],
            summary["average_transaction_value"],
        ) == (
            "37.40",
            6,
            3,
            2,
            "12.47",
        )
        products = (await client.get(f"{reports}/products")).json()
        assert [
            (row["rank"], row["product"], row["revenue"], row["quantity"]) for row in products
        ] == [
            (1, "Kopi Bubuk", "25.10", 3),
            (2, "Teh", "12.30", 3),
        ]
        quality = (await client.get(f"{reports}/quality")).json()
        assert (quality["duplicate_records"], quality["conflicting_records"]) == (1, 2)
        for kind in ("csv", "xlsx"):
            response = await client.get(f"{reports}/export", params={"format": kind})
            assert response.status_code == 200
            assert response.headers["Content-Disposition"].endswith(f'.{kind}"')
            if kind == "csv":
                assert response.headers["Content-Type"].startswith("text/csv")
            else:
                assert response.content.startswith(b"PK")

        empty, _ = execute_run(
            sessions,
            seed(
                sessions,
                b"transaction_id,product,quantity,price\n0001,Teh,0,0.10\n",
            ),
        )
        other = (await client.get(f"/api/v1/analytics/{empty.id}/summary")).json()
        assert (
            other["transaction_count"],
            other["total_revenue"],
            other["average_transaction_value"],
        ) == (
            0,
            "0.00",
            "0.00",
        )
        assert (await client.get(f"/api/v1/analytics/{empty.id}/products")).json() == []
        assert (await client.get(f"{reports}/summary")).json() == summary
        assert Decimal(summary["total_revenue"]) == sum(Decimal(row["revenue"]) for row in products)


@pytest.mark.anyio
async def test_rest_retry_reuses_ingestion_after_etl_contention(sessions, monkeypatch):
    config = settings()
    job = rest_job(sessions, config)
    fetch_count = 0
    etl_count = 0
    real_etl = service.execute_run

    async def fetch(_settings, _name):
        nonlocal fetch_count
        fetch_count += 1
        if fetch_count == 1:
            raise DatasetError(
                "upstream_http_error",
                "The upstream is temporarily unavailable.",
                502,
                retryable=True,
            )
        return parse_json(JSON_SALES, 10)

    def etl(*args, **kwargs):
        nonlocal etl_count
        etl_count += 1
        if etl_count == 1:
            raise ETLProblem(409, "etl_in_progress", "ETL is already running.")
        return real_etl(*args, **kwargs)

    monkeypatch.setattr(service, "fetch_api", fetch)
    monkeypatch.setattr(service, "execute_run", etl)
    result, created = await service.run_job(sessions, config, job.id)
    assert created and result.status == "completed" and result.attempt_count == 3
    assert (fetch_count, etl_count) == (2, 2)
    with sessions() as session:
        attempts = session.scalars(select(Attempt).order_by(Attempt.number)).all()
        assert [item.status for item in attempts] == ["failed", "failed", "completed"]
        assert attempts[1].ingestion_id == attempts[2].ingestion_id == result.ingestion_id
        assert (
            session.scalar(
                select(func.count())
                .select_from(IngestionRun)
                .where(IngestionRun.status == "completed")
            )
            == 1
        )
        assert session.scalar(select(func.count()).select_from(ETLExecution)) == 1
        assert session.scalar(select(func.count()).select_from(SalesOutcome)) == 1


@pytest.mark.anyio
async def test_bounded_attempts_and_manual_retry_keep_successful_stage(
    sessions, api_client, monkeypatch
):
    config = settings()
    job = rest_job(sessions, config)
    real_etl = service.execute_run

    async def fetch(_settings, _name):
        return parse_json(JSON_SALES, 10)

    def busy(*_args, **_kwargs):
        raise ETLProblem(409, "etl_in_progress", "ETL is already running.")

    monkeypatch.setattr(service, "fetch_api", fetch)
    with monkeypatch.context() as temporary:
        temporary.setattr(service, "execute_run", busy)
        failed, _ = await service.run_job(sessions, config, job.id)
    assert failed.status == "failed" and failed.attempt_count == 3 and failed.retryable

    async def unexpected_fetch(*_args):
        pytest.fail("Manual retry must reuse the successful REST ingestion.")

    monkeypatch.setattr(service, "fetch_api", unexpected_fetch)
    monkeypatch.setattr(service, "execute_run", real_etl)
    app = create_app(config)
    async with api_client(app) as client:
        app.state.database_sessions = sessions
        path = f"/api/v1/job-executions/{failed.id}/retry"
        response = await client.post(path)
        assert response.status_code == 201
        child = response.json()
        assert (child["status"], child["ingestion_id"], child["retry_of_id"]) == (
            "completed",
            str(failed.ingestion_id),
            str(failed.id),
        )
        repeated = await client.post(path)
        assert repeated.status_code == 200 and repeated.json() == child


@pytest.mark.anyio
async def test_permanent_invalid_ingestion_is_not_retried(sessions, api_client, monkeypatch):
    config = settings()
    job = rest_job(sessions, config)

    async def invalid(*_args):
        return parse_json(b"[]", 10)

    monkeypatch.setattr(service, "fetch_api", invalid)
    result, _ = await service.run_job(sessions, config, job.id)
    assert result.status == "failed" and result.error_code == "empty_dataset"
    assert (
        result.attempt_count == 1 and result.retryable is False and result.etl_execution_id is None
    )
    app = create_app(config)
    async with api_client(app) as client:
        app.state.database_sessions = sessions
        response = await client.post(f"/api/v1/job-executions/{result.id}/retry")
        assert response.status_code == 409


@pytest.mark.anyio
async def test_interrupted_execution_resumes_first_incomplete_stage(sessions, monkeypatch):
    config = settings()
    job = rest_job(sessions, config)
    ingestion_id = seed(sessions)
    _, interrupted, _ = service.prepare(sessions, config, job.id, "scheduled", None)
    service.begin_attempt(sessions, interrupted.id)
    with sessions.begin() as session:
        service.get_execution(session, interrupted.id).ingestion_id = ingestion_id
        session.get(Attempt, (interrupted.id, 1)).ingestion_id = ingestion_id

    async def unexpected_fetch(*_args):
        pytest.fail("Recovery must use the completed ingestion.")

    monkeypatch.setattr(service, "fetch_api", unexpected_fetch)
    result, created = await service.run_job(sessions, config, job.id, "scheduled")
    assert not created and result.id == interrupted.id and result.status == "completed"
    assert result.attempt_count == 2 and result.ingestion_id == ingestion_id
    with sessions() as session:
        assert session.get(Attempt, (result.id, 1)).error_code == "execution_interrupted"


@pytest.mark.anyio
async def test_concurrent_job_trigger_replies_conflict(sessions, api_client, monkeypatch):
    config = settings()
    job = rest_job(sessions, config)
    reached, resume = asyncio.Event(), asyncio.Event()

    async def paused(*_args):
        reached.set()
        await asyncio.wait_for(resume.wait(), timeout=15)
        return parse_json(JSON_SALES, 10)

    monkeypatch.setattr(service, "fetch_api", paused)
    first = asyncio.create_task(service.run_job(sessions, config, job.id))
    try:
        await asyncio.wait_for(reached.wait(), timeout=15)
        app = create_app(config)
        async with api_client(app) as client:
            app.state.database_sessions = sessions
            second = await client.post(f"{JOBS}/{job.id}/run")
            assert second.status_code == 409
            assert second.json()["error"]["code"] == "job_in_progress"
    finally:
        resume.set()
    result, _ = await first
    assert result.status == "completed"
    with sessions() as session:
        assert session.scalar(select(func.count()).select_from(PipelineExecution)) == 1
        assert session.get(Job, job.id).enabled


@pytest.mark.anyio
async def test_ingestion_failure_is_saved_if_first_database_write_fails(sessions, monkeypatch):
    config = settings()
    job = rest_job(sessions, config)
    calls = 0

    async def fetch(_settings, _name):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise DatasetError("upstream_timeout", "The source timed out.", 504, retryable=True)
        return parse_json(JSON_SALES, 20)

    def lose_failure_write(*_args):
        raise OperationalError("synthetic", None, SerializationFailure("synthetic"))

    monkeypatch.setattr(service, "fetch_api", fetch)
    monkeypatch.setattr(ingestion_service, "save_failure", lose_failure_write)
    result, _ = await service.run_job(sessions, config, job.id)
    assert calls == result.attempt_count == 2
    assert result.status == "completed"
    with sessions() as session:
        first = session.get(Attempt, (result.id, 1))
        failed_ingestion = session.get(IngestionRun, first.ingestion_id)
        assert first.retryable and first.status == "failed"
        assert failed_ingestion.status == "failed" and failed_ingestion.finished_at is not None
        assert failed_ingestion.id != result.ingestion_id


@pytest.mark.anyio
async def test_transient_etl_rollback_is_checkpointed_and_retried(sessions, monkeypatch):
    config = settings()
    ingestion_id = seed(sessions)
    job = service.create_job(
        sessions,
        config,
        JobCreate(
            name="ETL retry",
            pipeline_type="existing_etl",
            interval_seconds=60,
            source_ingestion_id=ingestion_id,
        ),
    )
    real_save = etl_service.save_outcomes
    count = 0

    def fail_once(session, run_id, source, outcomes):
        nonlocal count
        count += 1
        real_save(session, run_id, source, outcomes)
        if count == 1:
            assert session.scalar(select(func.count()).select_from(SalesOutcome)) == 6
            raise OperationalError("synthetic", None, SerializationFailure("synthetic"))

    monkeypatch.setattr(etl_service, "save_outcomes", fail_once)
    result, _ = await service.run_job(sessions, config, job.id)
    assert result.status == "completed" and result.attempt_count == 2
    with sessions() as session:
        attempts = session.scalars(select(Attempt).order_by(Attempt.number)).all()
        assert attempts[0].status == "failed" and attempts[0].retryable
        assert attempts[0].error_code == "etl_processing_failed"
        assert attempts[0].ingestion_id == attempts[1].ingestion_id == ingestion_id
        assert session.get(ETLExecution, attempts[0].etl_execution_id).status == "failed"
        assert session.scalar(select(func.count()).select_from(SalesOutcome)) == 6
        assert session.scalar(select(func.count()).select_from(IngestionRun)) == 1
