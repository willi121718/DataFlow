"""Create the local automation registry and execution ledger."""

import sqlalchemy as sa
from alembic import op

revision = "wp04_0001"
down_revision = "wp03_0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "automation_jobs",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("name", sa.String(100), nullable=False),
        sa.Column("pipeline_type", sa.String(16), nullable=False),
        sa.Column("source_ingestion_id", sa.Uuid(), sa.ForeignKey("ingestion_runs.id")),
        sa.Column("source_name", sa.String(64)),
        sa.Column("interval_seconds", sa.Integer(), nullable=False),
        sa.Column("enabled", sa.Boolean(), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.CheckConstraint(
            "(pipeline_type = 'existing_etl' AND source_ingestion_id IS NOT NULL AND source_name IS NULL) "
            "OR (pipeline_type = 'rest_etl' AND source_ingestion_id IS NULL AND source_name IS NOT NULL)",
            name="ck_automation_source",
        ),
        sa.CheckConstraint("interval_seconds > 0", name="ck_automation_interval"),
    )
    op.create_table(
        "pipeline_executions",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("job_id", sa.Uuid(), sa.ForeignKey("automation_jobs.id"), nullable=False),
        sa.Column("retry_of_id", sa.Uuid(), sa.ForeignKey("pipeline_executions.id")),
        sa.Column("trigger_type", sa.String(16), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False),
        sa.Column("max_attempts", sa.Integer(), nullable=False),
        sa.Column(
            "started_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.Column("next_attempt_at", sa.DateTime(timezone=True)),
        sa.Column("ingestion_id", sa.Uuid(), sa.ForeignKey("ingestion_runs.id")),
        sa.Column("etl_execution_id", sa.Uuid()),
        sa.Column("retryable", sa.Boolean(), nullable=False),
        sa.Column("error_code", sa.String(64)),
        sa.Column("error_detail", sa.String(512)),
        sa.ForeignKeyConstraint(
            ("etl_execution_id", "ingestion_id"),
            ("etl_executions.id", "etl_executions.ingestion_id"),
            name="fk_pipeline_etl_lineage",
        ),
        sa.UniqueConstraint("retry_of_id", name="uq_pipeline_retry_of"),
        sa.CheckConstraint("trigger_type IN ('manual', 'scheduled')", name="ck_pipeline_trigger"),
        sa.CheckConstraint(
            "max_attempts BETWEEN 1 AND 10 AND attempt_count BETWEEN 0 AND max_attempts",
            name="ck_pipeline_attempt_budget",
        ),
        sa.CheckConstraint(
            "status IN ('running', 'retry_wait', 'completed', 'failed') AND "
            "((status IN ('completed', 'failed')) = (finished_at IS NOT NULL)) AND "
            "((status = 'retry_wait') = (next_attempt_at IS NOT NULL))",
            name="ck_pipeline_state",
        ),
        sa.CheckConstraint(
            "(etl_execution_id IS NULL OR ingestion_id IS NOT NULL) AND "
            "(status <> 'completed' OR etl_execution_id IS NOT NULL)",
            name="ck_pipeline_stage_lineage",
        ),
    )
    op.create_index(
        "uq_pipeline_active_job",
        "pipeline_executions",
        ["job_id"],
        unique=True,
        postgresql_where=sa.text("status IN ('running', 'retry_wait')"),
    )
    op.create_index(
        "ix_pipeline_job_started_id", "pipeline_executions", ["job_id", "started_at", "id"]
    )
    op.create_table(
        "pipeline_attempts",
        sa.Column(
            "execution_id", sa.Uuid(), sa.ForeignKey("pipeline_executions.id"), primary_key=True
        ),
        sa.Column("number", sa.Integer(), primary_key=True),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column(
            "started_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.Column("ingestion_id", sa.Uuid(), sa.ForeignKey("ingestion_runs.id")),
        sa.Column("etl_execution_id", sa.Uuid(), sa.ForeignKey("etl_executions.id")),
        sa.Column("retryable", sa.Boolean(), nullable=False),
        sa.Column("error_code", sa.String(64)),
        sa.Column("error_detail", sa.String(512)),
        sa.CheckConstraint("number BETWEEN 1 AND 10", name="ck_pipeline_attempt_number"),
        sa.CheckConstraint(
            "status IN ('running', 'completed', 'failed') AND "
            "((status = 'running') = (finished_at IS NULL))",
            name="ck_pipeline_attempt_state",
        ),
    )


def downgrade() -> None:
    op.drop_table("pipeline_attempts")
    op.drop_table("pipeline_executions")
    op.drop_table("automation_jobs")
