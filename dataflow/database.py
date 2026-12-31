from pydantic import SecretStr
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker


class Base(DeclarativeBase):
    """Shared metadata for future DataFlow models and Alembic."""


def create_database_engine(database_url: SecretStr) -> Engine:
    return create_engine(
        database_url.get_secret_value(),
        connect_args={"connect_timeout": 3},
        hide_parameters=True,
        pool_pre_ping=True,
        pool_timeout=3,
    )


def check_database(sessions: sessionmaker[Session]) -> None:
    with sessions() as session:
        session.execute(text("SELECT 1")).scalar_one()
