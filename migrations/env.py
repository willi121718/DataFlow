from alembic import context
from sqlalchemy.exc import SQLAlchemyError

from dataflow.config import Settings
from dataflow.database import Base, create_database_engine


def run_migrations_offline() -> None:
    context.configure(dialect_name="postgresql", target_metadata=Base.metadata, literal_binds=True)
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    database_url = Settings().database_url
    if database_url is None:
        raise SystemExit("Set DATABASE_URL to the provisioned DataFlow PostgreSQL database.")

    engine = create_database_engine(database_url)
    try:
        with engine.connect() as connection:
            context.configure(connection=connection, target_metadata=Base.metadata)
            with context.begin_transaction():
                context.run_migrations()
    except SQLAlchemyError:
        raise SystemExit("DataFlow database connection or migration failed.") from None
    finally:
        engine.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
