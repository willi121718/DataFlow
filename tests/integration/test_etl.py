import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from threading import Event
from uuid import uuid4

import pytest
from alembic import command
from alembic.migration import MigrationContext
from sqlalchemy import func, inspect, select, text
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import sessionmaker

from dataflow.config import Settings
from dataflow.etl import service
from dataflow.etl.models import ETLExecution, SalesOutcome
from dataflow.etl.transformation import RULES_VERSION
from dataflow.ingestion.files import parse_csv
from dataflow.ingestion.models import RejectedRecord, ValidatedRecord
from dataflow.ingestion.records import validate_records
from dataflow.ingestion.service import save_result
from dataflow.ingestion.service import start_run as start_ingestion
from dataflow.main import create_app

pytestmark = pytest.mark.integration
SAMPLE = Path(__file__).resolve().parents[2] / "samples" / "wp03" / "sales.csv"
INGEST = "/api/v1/ingestions"
ETL = "/api/v1/etl/runs"


def seed(sessions):
    ingestion_id = start_ingestion(sessions, "csv", None)
    save_result(sessions, ingestion_id, validate_records(parse_csv(SAMPLE.read_bytes(), 100)))
    return ingestion_id


@pytest.fixture
def sessions(isolated_schema):
    connection, config, _ = isolated_schema
    command.upgrade(config, "wp03_0001")
    return sessionmaker(connection, join_transaction_mode="create_savepoint")


def test_wp03_migration_round_trip_preserves_ingestion(isolated_schema) -> None:
    connection, config, schema = isolated_schema
    command.upgrade(config, "wp02_0001")
    ingestion_id = seed(sessionmaker(connection, join_transaction_mode="create_savepoint"))
    count_source = (
        select(func.count())
        .select_from(ValidatedRecord)
        .where(ValidatedRecord.ingestion_id == ingestion_id)
    )
    prior = set(inspect(connection).get_table_names(schema=schema))
    assert connection.scalar(count_source) == 6
    command.upgrade(config, "wp03_0001")
    assert MigrationContext.configure(connection).get_current_heads() == ("wp03_0001",)
    assert set(inspect(connection).get_table_names(schema=schema)) - prior == {
        "etl_executions",
        "etl_sales_outcomes",
    }
    assert connection.scalar(text("SELECT current_schema()")) == schema
    command.downgrade(config, "wp02_0001")
    assert MigrationContext.configure(connection).get_current_heads() == ("wp02_0001",)
    assert set(inspect(connection).get_table_names(schema=schema)) == prior
    assert connection.scalar(count_source) == 6
    assert connection.scalar(select(func.count()).select_from(RejectedRecord)) == 1


@pytest.mark.anyio
async def test_etl_report_lineage_pagination_and_idempotency(sessions, api_client) -> None:
    app = create_app(Settings(database_url=None, _env_file=None))
    async with api_client(app) as client:
        app.state.database_sessions = sessions
        ingested = await client.post(
            f"{INGEST}/csv", files={"file": ("sales.csv", SAMPLE.read_bytes())}
        )
        assert ingested.status_code == 201
        ingestion_id = ingested.json()["id"]
        source_url = f"{INGEST}/{ingestion_id}"
        original_records = (await client.get(f"{source_url}/records")).json()
        original_errors = (await client.get(f"{source_url}/errors")).json()
        assert [row["source_record"] for row in original_records["items"]] == list(range(2, 8))
        assert original_errors["total"] == 1

        response = await client.post(ETL, json={"ingestion_id": ingestion_id})
        assert response.status_code == 201
        run = response.json()
        run_url = response.headers["Location"]
        assert (await client.get(run_url)).json() == run
        assert run["status"] == "completed"

        processed = (
            await client.get(f"{run_url}/records", params={"offset": 1, "limit": 1})
        ).json()
        assert processed["total"] == 3
        assert processed["items"] == [
            {
                "ingestion_id": ingestion_id,
                "source_record": 6,
                "transaction_id": "0010",
                "product": "Teh",
                "quantity": 3,
                "price": "4.10",
                "total_amount": "12.30",
            }
        ]
        issues = (await client.get(f"{run_url}/issues")).json()
        assert issues["total"] == 3
        assert [
            (r["source_record"], r["canonical_source_record"], r["kind"]) for r in issues["items"]
        ] == [(3, 2, "duplicate"), (4, 2, "conflict"), (5, 2, "conflict")]
        assert {r["transaction_id"] for r in issues["items"]} == {"0007"}
        assert {r["ingestion_id"] for r in issues["items"]} == {ingestion_id}
        quality = (await client.get(f"{run_url}/quality")).json()
        assert (
            quality["ingestion_total_records"],
            quality["input_validated_records"],
            quality["ingestion_rejected_records"],
        ) == (7, 6, 1)
        assert (
            quality["processed_records"],
            quality["duplicate_records"],
            quality["conflicting_records"],
        ) == (3, 1, 2)
        assert (
            quality["total_revenue"],
            quality["total_quantity"],
            quality["unique_products"],
        ) == (
            "37.40",
            6,
            2,
        )

        repeated = await client.post(ETL, json={"ingestion_id": ingestion_id})
        assert repeated.status_code == 200
        assert repeated.json() == run
        assert (await client.get(f"{source_url}/records")).json() == original_records
        assert (await client.get(f"{source_url}/errors")).json() == original_errors

        second = await client.post(ETL, json={"ingestion_id": str(seed(sessions))})
        assert second.status_code == 201
        assert (await client.get(second.headers["Location"] + "/quality")).json() == quality
        first_page = (await client.get(ETL, params={"limit": 1})).json()
        next_page = (await client.get(ETL, params={"offset": 1, "limit": 1})).json()
        assert first_page["total"] == next_page["total"] == 2
        assert {first_page["items"][0]["id"], next_page["items"][0]["id"]} == {
            run["id"],
            second.json()["id"],
        }
        assert (await client.get(f"{run_url}/issues", params={"limit": 101})).status_code == 422


@pytest.mark.anyio
async def test_empty_validated_dataset_and_ineligible_sources(sessions, api_client) -> None:
    app = create_app(Settings(database_url=None, _env_file=None))
    header = b"transaction_id,product,quantity,price\n"
    async with api_client(app) as client:
        app.state.database_sessions = sessions
        missing = await client.post(ETL, json={"ingestion_id": str(uuid4())})
        assert missing.status_code == 404
        assert missing.json()["error"]["code"] == "ingestion_not_found"
        failed = await client.post(
            f"{INGEST}/csv", files={"file": ("bad.csv", header + b'1,"Kopi')}
        )
        assert failed.status_code == 422
        rejected = await client.post(ETL, json={"ingestion_id": failed.json()["id"]})
        assert rejected.status_code == 409
        assert rejected.json()["error"]["code"] == "ingestion_not_completed"

        empty = await client.post(
            f"{INGEST}/csv", files={"file": ("empty-valid.csv", header + b"0001,Kopi,0,1.00\n")}
        )
        assert empty.status_code == 201
        processed = await client.post(ETL, json={"ingestion_id": empty.json()["id"]})
        assert processed.status_code == 201
        url = processed.headers["Location"]
        quality = (await client.get(f"{url}/quality")).json()
        assert quality["ingestion_total_records"] == quality["ingestion_rejected_records"] == 1
        assert quality["input_validated_records"] == 0
        assert quality["total_revenue"] == quality["acceptance_rate"] == "0.00"
        assert (await client.get(f"{url}/records")).json()["total"] == 0
        assert (await client.get(ETL)).json()["total"] == 1


@pytest.mark.anyio
async def test_rollback_preserves_failed_history_and_allows_retry(
    sessions, api_client, monkeypatch
):
    ingestion_id = seed(sessions)
    original_save = service.save_outcomes

    def fail_after_insert(session, run_id, source_id, outcomes):
        original_save(session, run_id, source_id, outcomes)
        assert session.scalar(select(func.count()).select_from(SalesOutcome)) == 6
        raise SQLAlchemyError("Synthetic failure after persistence.")

    app = create_app(Settings(database_url=None, _env_file=None))
    async with api_client(app) as client:
        app.state.database_sessions = sessions
        with monkeypatch.context() as patches:
            patches.setattr(service, "save_outcomes", fail_after_insert)
            failed = await client.post(ETL, json={"ingestion_id": str(ingestion_id)})
        assert failed.status_code == 500
        assert failed.json()["error"]["code"] == "etl_processing_failed"
        failed_url = failed.headers["Location"]
        assert (await client.get(failed_url)).json()["status"] == "failed"
        assert (await client.get(f"{failed_url}/records")).json()["total"] == 0
        assert (await client.get(f"{failed_url}/issues")).json()["total"] == 0
        assert (await client.get(f"{failed_url}/quality")).status_code == 409
        retried = await client.post(ETL, json={"ingestion_id": str(ingestion_id)})
        assert retried.status_code == 201
        assert retried.headers["Location"] != failed_url
        assert (await client.get(ETL)).json()["total"] == 2
        assert (await client.get(failed_url)).json()["status"] == "failed"


@pytest.mark.anyio
async def test_concurrent_request_is_refused_by_postgresql_lock(
    sessions, isolated_schema, api_client, monkeypatch
) -> None:
    ingestion_id = seed(sessions)
    connection, _, _ = isolated_schema
    entered, resume = Event(), Event()
    original_extract = service.extract_sales

    def pause_first(session, identifier):
        entered.set()
        if not resume.wait(30):
            raise TimeoutError("The competing test request did not finish.")
        return original_extract(session, identifier)

    monkeypatch.setattr(service, "extract_sales", pause_first)
    competing_app = create_app(Settings(database_url=None, _env_file=None))
    with ThreadPoolExecutor(max_workers=1) as executor:
        first = executor.submit(service.execute_run, sessions, ingestion_id)
        try:
            assert await asyncio.to_thread(entered.wait, 20)
            async with api_client(competing_app) as client:
                # A separate connection contends on the same lock before looking up the source.
                competing_app.state.database_sessions = sessionmaker(connection.engine)
                competing = await client.post(ETL, json={"ingestion_id": str(ingestion_id)})
                assert competing.status_code == 409
                assert competing.json()["error"]["code"] == "etl_in_progress"
        finally:
            resume.set()
        execution, created = first.result(timeout=30)
    assert created and execution.status == "completed"
    with sessions() as session:
        assert session.scalar(select(func.count()).select_from(ETLExecution)) == 1
        assert session.scalar(select(func.count()).select_from(SalesOutcome)) == 6


def test_postgresql_rejects_second_completed_execution_for_same_rules(sessions) -> None:
    ingestion_id = seed(sessions)
    _, created = service.execute_run(sessions, ingestion_id)
    assert created
    with (
        pytest.raises(IntegrityError, match="uq_etl_successful_rules"),
        sessions.begin() as session,
    ):
        session.add(
            ETLExecution(
                id=uuid4(),
                ingestion_id=ingestion_id,
                rules_version=RULES_VERSION,
                status="completed",
                quality={},
                finished_at=datetime.now(UTC),
            )
        )
