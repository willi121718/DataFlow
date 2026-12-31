from pathlib import Path
from uuid import uuid4

import pytest
from alembic.config import Config
from sqlalchemy import inspect, text
from sqlalchemy.engine import make_url
from sqlalchemy.schema import CreateSchema

from dataflow.config import Settings
from dataflow.database import create_database_engine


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
    schema = f"dataflow_test_{uuid4().hex}"
    try:
        with engine.connect() as connection:
            transaction = connection.begin()
            try:
                connection.execute(CreateSchema(schema))
                connection.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                assert connection.scalar(text("SELECT current_schema()")) == schema
                config = Config(Path(__file__).resolve().parents[2] / "alembic.ini")
                config.attributes["connection"] = connection
                yield connection, config, schema
            finally:
                transaction.rollback()
            assert not inspect(connection).has_schema(schema)
    finally:
        engine.dispose()
