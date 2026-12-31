from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from alembic import command
from alembic.config import Config
from alembic.migration import MigrationContext
from sqlalchemy import event, func, inspect, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import sessionmaker
from sqlalchemy.schema import CreateSchema

from dataflow.config import Settings
from dataflow.database import Base, create_database_engine
from dataflow.ingestion.models import RejectedRecord, ValidatedRecord
from dataflow.ingestion.rest import fetch_api
from dataflow.ingestion.service import start_run
from dataflow.main import create_app

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[2]
SAMPLES = ROOT / "samples" / "wp02"
BASE = "/api/v1/ingestions"


@pytest.fixture
def isolated_schema():
    settings = Settings()
    if settings.database_url is None:
        pytest.skip("Requires the approved local DataFlow PostgreSQL DATABASE_URL.")

    url = make_url(settings.database_url.get_secret_value())
    assert (url.host, url.port, url.database, url.username) == (
        "127.0.0.1",
        5432,
        "dataflow_dev",
        "dataflow_app",
    )
    engine = create_database_engine(settings.database_url)
    schema = f"wp02_test_{uuid4().hex}"
    try:
        with engine.connect() as connection:
            transaction = connection.begin()
            try:
                connection.execute(CreateSchema(schema))
                connection.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                assert connection.scalar(text("SELECT current_schema()")) == schema
                config = Config(ROOT / "alembic.ini")
                config.attributes["connection"] = connection
                yield connection, config, schema
            finally:
                transaction.rollback()
            assert not inspect(connection).has_schema(schema)
    finally:
        engine.dispose()


@pytest.fixture
def sessions(isolated_schema):
    connection, config, _ = isolated_schema
    command.upgrade(config, "head")
    return sessionmaker(connection, join_transaction_mode="create_savepoint")


def test_migration_up_and_down_in_isolated_schema(isolated_schema) -> None:
    connection, config, schema = isolated_schema
    assert not inspect(connection).get_table_names(schema=schema)
    command.upgrade(config, "head")
    assert set(inspect(connection).get_table_names(schema=schema)) == {
        "alembic_version",
        *Base.metadata.tables,
    }
    assert MigrationContext.configure(connection).get_current_heads() == ("wp02_0001",)
    assert connection.scalar(text("SELECT current_schema()")) == schema
    command.downgrade(config, "base")
    assert set(inspect(connection).get_table_names(schema=schema)) == {"alembic_version"}
    assert not MigrationContext.configure(connection).get_current_heads()


def test_database_rejects_money_that_would_require_rounding(sessions) -> None:
    run_id = start_run(sessions, "csv", None)
    with pytest.raises(IntegrityError, match="ck_validated_price"), sessions.begin() as session:
        session.add(
            ValidatedRecord(
                ingestion_id=run_id,
                source_record=2,
                transaction_id="0007",
                product="Kopi",
                quantity=1,
                price=Decimal("0.001"),
            )
        )


@pytest.mark.anyio
async def test_three_ingestion_endpoints_and_paginated_results(sessions, api_client, monkeypatch):
    async def mocked_fetch(settings, name):
        transport = httpx.MockTransport(
            lambda _: httpx.Response(200, content=(SAMPLES / "sales.json").read_bytes())
        )
        return await fetch_api(settings, name, transport=transport)

    monkeypatch.setattr("dataflow.ingestion.api.fetch_api", mocked_fetch)
    app = create_app(
        Settings(
            database_url=None,
            ingestion_api_sources={"sales": "http://127.0.0.1:9000/sales.json"},
            ingestion_allow_loopback_sources=True,
            _env_file=None,
        )
    )
    async with api_client(app) as client:
        app.state.database_sessions = sessions
        responses = [
            await client.post(
                f"{BASE}/csv",
                files={"file": ("untrusted.bin", (SAMPLES / "sales.csv").read_bytes())},
            ),
            await client.post(
                f"{BASE}/excel",
                files={"file": ("report.xlsx", (SAMPLES / "sales.xlsx").read_bytes())},
            ),
            await client.post(f"{BASE}/api", json={"source": "sales"}),
        ]
        for kind, first, response in zip(("csv", "excel", "api"), (2, 2, 1), responses):
            assert response.status_code == 201
            run = response.json()
            assert run["source_type"] == kind and run["status"] == "completed"
            assert (run["total_records"], run["valid_records"], run["rejected_records"]) == (
                3,
                2,
                1,
            )
            address = f"{BASE}/{run['id']}"
            assert (await client.get(address)).json() == run
            page = (await client.get(f"{address}/records", params={"limit": 1, "offset": 1})).json()
            assert page["total"] == 2
            assert page["items"][0]["transaction_id"] == "0007"
            assert page["items"][0]["source_record"] == first + 1
            assert page["items"][0]["price"] == "0.10"
            audit = (await client.get(f"{address}/errors")).json()
            assert audit["total"] == 1
            assert audit["items"][0]["source_record"] == first + 2
            assert audit["items"][0]["original_payload"]["transaction_id"] == "0008"
            assert audit["items"][0]["error_code"] == "invalid_quantity"

        first_page = (await client.get(BASE, params={"limit": 2})).json()
        next_page = (await client.get(BASE, params={"limit": 2, "offset": 2})).json()
        assert first_page["total"] == next_page["total"] == 3
        assert len(first_page["items"]) == 2 and len(next_page["items"]) == 1
        assert {run["id"] for run in first_page["items"]}.isdisjoint(
            run["id"] for run in next_page["items"]
        )
        assert (await client.get(BASE, params={"limit": 101})).status_code == 422
        assert (await client.get(f"{BASE}/{uuid4()}/records")).status_code == 404
        assert (
            await client.post(f"{BASE}/api", json={"source": "sales", "url": "http://127.0.0.1"})
        ).status_code == 422


@pytest.mark.anyio
async def test_failed_dataset_is_auditable_with_unknown_count(sessions, api_client):
    app = create_app(Settings(database_url=None, ingestion_max_upload_bytes=128, _env_file=None))
    async with api_client(app) as client:
        app.state.database_sessions = sessions
        over_limit = await client.post(f"{BASE}/csv", files={"file": ("large.csv", b"x" * 129)})
        malformed = await client.post(
            f"{BASE}/csv",
            files={"file": ("bad.csv", b'transaction_id,product,quantity,price\n1,"Kopi')},
        )
        for response, status, error in (
            (over_limit, 413, "upload_limit"),
            (malformed, 422, "malformed_csv"),
        ):
            assert response.status_code == status
            run = response.json()
            assert run["status"] == "failed"
            assert run["error_code"] == error
            assert run["total_records"] is None
            assert run["valid_records"] == run["rejected_records"] == 0
            assert (await client.get(f"{BASE}/{run['id']}")).json() == run


@pytest.mark.anyio
async def test_persistence_rollback_preserves_failed_history(sessions, api_client):
    def fail_after_flush(session, _context):
        if any(isinstance(item, ValidatedRecord) for item in session.new):
            assert session.scalar(select(func.count()).select_from(ValidatedRecord)) == 2
            assert session.scalar(select(func.count()).select_from(RejectedRecord)) == 1
            raise SQLAlchemyError("Synthetic error after the ingestion rows were flushed.")

    event.listen(sessions, "after_flush", fail_after_flush)
    app = create_app(Settings(database_url=None, _env_file=None))
    async with api_client(app) as client:
        app.state.database_sessions = sessions
        response = await client.post(
            f"{BASE}/csv", files={"file": ("sales.csv", (SAMPLES / "sales.csv").read_bytes())}
        )
        assert response.status_code == 500
        run = response.json()
        assert run["status"] == "failed"
        assert run["error_code"] == "persistence_failed"
        assert run["total_records"] is None
        for path in ("records", "errors"):
            result = (await client.get(f"{BASE}/{run['id']}/{path}")).json()
            assert result["items"] == [] and result["total"] == 0
