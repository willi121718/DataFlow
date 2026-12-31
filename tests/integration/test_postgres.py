import pytest
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import SQLAlchemyError

from dataflow.config import Settings
from dataflow.database import create_database_engine
from dataflow.main import create_app

pytestmark = [pytest.mark.integration, pytest.mark.anyio]


async def test_postgres_readiness_and_alembic_on_the_dedicated_database(api_client) -> None:
    settings = Settings()
    if settings.database_url is None:
        pytest.skip("Requires approval and the dedicated DataFlow DATABASE_URL.")

    url = make_url(settings.database_url.get_secret_value())
    assert url.database == "dataflow_dev", "Point DATABASE_URL to the dedicated DataFlow database."
    assert url.username == "dataflow_app", "Use the dedicated DataFlow role."

    engine = create_database_engine(settings.database_url)
    try:
        with engine.connect() as connection:
            identity = connection.execute(text("SELECT current_database(), current_user")).one()
            assert tuple(identity) == ("dataflow_dev", "dataflow_app")
            heads = ScriptDirectory.from_config(Config("alembic.ini")).get_heads()
            assert set(MigrationContext.configure(connection).get_current_heads()) == set(heads)
    except SQLAlchemyError:
        pytest.fail(
            "Could not verify connectivity on the dedicated DataFlow database.", pytrace=False
        )
    finally:
        engine.dispose()

    async with api_client(create_app(settings)) as client:
        response = await client.get("/health/ready")
        assert response.status_code == 200
        assert response.json() == {"status": "ready"}
