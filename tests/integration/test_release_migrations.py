import pytest
from alembic import command
from alembic.migration import MigrationContext
from sqlalchemy import inspect

pytestmark = pytest.mark.integration


def test_full_release_migration_chain_from_empty_schema_and_back(isolated_schema):
    connection, config, schema = isolated_schema
    migration = MigrationContext.configure(connection)
    assert migration.get_current_heads() == ()

    for revision in ("wp02_0001", "wp03_0001", "wp04_0001"):
        command.upgrade(config, revision)
        assert migration.get_current_heads() == (revision,)

    inspector = inspect(connection)
    tables = set(inspector.get_table_names(schema=schema))
    assert {"automation_jobs", "pipeline_executions", "pipeline_attempts"} <= tables
    execution_links = inspector.get_foreign_keys("pipeline_executions", schema=schema)
    assert any(
        key["name"] == "fk_pipeline_etl_lineage"
        and key["constrained_columns"] == ["etl_execution_id", "ingestion_id"]
        for key in execution_links
    )
    indexes = inspector.get_indexes("pipeline_executions", schema=schema)
    active = next(index for index in indexes if index["name"] == "uq_pipeline_active_job")
    assert active["unique"] and active["column_names"] == ["job_id"]
    assert "retry_wait" in str(active["dialect_options"]["postgresql_where"])
    command.check(config)

    command.downgrade(config, "base")
    assert migration.get_current_heads() == ()
    assert set(inspect(connection).get_table_names(schema=schema)) == {"alembic_version"}

    command.upgrade(config, "head")
    command.current(config)
    assert migration.get_current_heads() == ("wp04_0001",)
    assert set(inspect(connection).get_table_names(schema=schema)) == tables
    command.check(config)
