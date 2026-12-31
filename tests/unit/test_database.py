from pathlib import Path

import pytest
from alembic.config import Config
from alembic.script import ScriptDirectory
from pydantic import SecretStr
from sqlalchemy import create_engine, event
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, sessionmaker

from dataflow.automation.models import Job
from dataflow.database import Base, check_database, create_database_engine
from dataflow.etl.models import ETLExecution
from dataflow.ingestion.models import Dataset


@pytest.mark.parametrize("fail_query", [False, True])
def test_session_closes_even_when_the_probe_fails(fail_query: bool) -> None:
    engine = create_engine("sqlite+pysqlite://")
    closed: list[Session] = []

    class TrackedSession(Session):
        def close(self) -> None:
            super().close()
            closed.append(self)

    def fail(*_args: object) -> None:
        raise OperationalError("SELECT 1", {}, RuntimeError("simulated query failure"))

    if fail_query:
        event.listen(engine, "before_cursor_execute", fail)

    try:
        factory = sessionmaker(engine, class_=TrackedSession)
        if fail_query:
            with pytest.raises(OperationalError):
                check_database(factory)
        else:
            check_database(factory)
        assert len(closed) == 1
    finally:
        engine.dispose()


def test_engine_uses_the_synchronous_psycopg_dialect() -> None:
    engine = create_database_engine(SecretStr("postgresql+psycopg://test-role@localhost/test-db"))
    try:
        assert engine.dialect.name == "postgresql"
        assert engine.dialect.driver == "psycopg"
        assert not engine.dialect.is_async
        assert engine.hide_parameters
    finally:
        engine.dispose()


def test_alembic_has_a_script_template_and_one_project_head() -> None:
    root = Path(__file__).resolve().parents[2]
    config = Config(root / "alembic.ini")
    scripts = ScriptDirectory.from_config(config)

    assert Path(scripts.dir) == root / "migrations"
    assert (Path(scripts.dir) / "env.py").is_file()
    assert (Path(scripts.dir) / "script.py.mako").is_file()
    assert config.get_main_option("sqlalchemy.url") is None
    assert scripts.get_heads() == ["wp04_0001"]
    assert scripts.get_revision("wp04_0001").down_revision == "wp03_0001"
    assert scripts.get_revision("wp03_0001").down_revision == "wp02_0001"
    assert Dataset.metadata is Base.metadata
    assert ETLExecution.metadata is Base.metadata
    assert Job.metadata is Base.metadata
    assert set(Base.metadata.tables) == {
        "etl_executions",
        "etl_sales_outcomes",
        "ingestion_datasets",
        "ingestion_runs",
        "ingestion_validated_records",
        "ingestion_rejected_records",
        "automation_jobs",
        "pipeline_executions",
        "pipeline_attempts",
    }
