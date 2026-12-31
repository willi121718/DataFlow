from alembic import context
from sqlalchemy import Connection
from sqlalchemy.exc import SQLAlchemyError

from dataflow.config import Settings
from dataflow.database import create_database_engine
from dataflow.etl.models import ETLExecution

target_metadata = ETLExecution.metadata


def run_migrations_offline() -> None:
    context.configure(
        dialect_name="postgresql", target_metadata=target_metadata, literal_binds=True
    )
    with context.begin_transaction():
        context.run_migrations()


def migrate(connection: Connection) -> None:
    context.configure(connection=connection, target_metadata=target_metadata)
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    test_connection = context.config.attributes.get("connection")
    if test_connection is not None:
        migrate(test_connection)
        return
    database_url = Settings().database_url
    if database_url is None:
        raise SystemExit("Set DATABASE_URL to the provisioned DataFlow PostgreSQL database.")

    engine = create_database_engine(database_url)
    try:
        with engine.connect() as connection:
            migrate(connection)
    except SQLAlchemyError:
        raise SystemExit("DataFlow database connection or migration failed.") from None
    finally:
        engine.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
