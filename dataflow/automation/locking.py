from collections.abc import Iterator
from contextlib import contextmanager

from sqlalchemy import Connection, func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker


@contextmanager
def automation_lock(sessions: sessionmaker[Session], name: str) -> Iterator[Connection | None]:
    bind = sessions.kw["bind"]
    engine = bind.engine if isinstance(bind, Connection) else bind
    key = func.hashtextextended(f"dataflow:automation:{name}", 0)
    with engine.connect() as connection:
        acquired = connection.scalar(select(func.pg_try_advisory_lock(key)))
        try:
            connection.commit()
            yield connection if acquired else None
        finally:
            if acquired and not connection.invalidated:
                try:
                    connection.scalar(select(func.pg_advisory_unlock(key)))
                    connection.commit()
                except SQLAlchemyError:
                    connection.invalidate()
