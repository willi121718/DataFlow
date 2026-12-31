"""Create sales ETL executions and source outcomes."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "wp03_0001"
down_revision = "wp02_0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "etl_executions",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("ingestion_id", sa.Uuid(), sa.ForeignKey("ingestion_runs.id"), nullable=False),
        sa.Column("rules_version", sa.String(32), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("quality", postgresql.JSONB(none_as_null=True)),
        sa.Column("error_code", sa.String(64)),
        sa.Column("error_detail", sa.String(512)),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.UniqueConstraint("id", "ingestion_id", name="uq_etl_execution_lineage"),
        sa.CheckConstraint(
            "(status = 'processing' AND finished_at IS NULL AND quality IS NULL "
            "AND error_code IS NULL AND error_detail IS NULL) OR "
            "(status = 'completed' AND finished_at IS NOT NULL AND quality IS NOT NULL "
            "AND error_code IS NULL AND error_detail IS NULL) OR "
            "(status = 'failed' AND finished_at IS NOT NULL AND quality IS NULL "
            "AND error_code IS NOT NULL AND error_detail IS NOT NULL)",
            name="ck_etl_execution_state",
        ),
    )
    op.create_index("ix_etl_executions_ingestion_id", "etl_executions", ["ingestion_id"])
    op.create_index("ix_etl_execution_created_id", "etl_executions", ["created_at", "id"])
    op.create_index(
        "uq_etl_successful_rules",
        "etl_executions",
        ["ingestion_id", "rules_version"],
        unique=True,
        postgresql_where=sa.text("status = 'completed'"),
    )
    op.create_table(
        "etl_sales_outcomes",
        sa.Column("run_id", sa.Uuid(), primary_key=True),
        sa.Column("ingestion_id", sa.Uuid(), nullable=False),
        sa.Column("source_record", sa.Integer(), primary_key=True),
        sa.Column("kind", sa.String(16), nullable=False),
        sa.Column("canonical_source_record", sa.Integer()),
        sa.Column("total_amount", sa.Numeric()),
        sa.ForeignKeyConstraint(
            ("run_id", "ingestion_id"),
            ("etl_executions.id", "etl_executions.ingestion_id"),
            name="fk_etl_outcome_execution",
        ),
        sa.ForeignKeyConstraint(
            ("ingestion_id", "source_record"),
            (
                "ingestion_validated_records.ingestion_id",
                "ingestion_validated_records.source_record",
            ),
            name="fk_etl_outcome_source",
        ),
        sa.ForeignKeyConstraint(
            ("run_id", "canonical_source_record"),
            ("etl_sales_outcomes.run_id", "etl_sales_outcomes.source_record"),
            name="fk_etl_outcome_canonical",
        ),
        sa.CheckConstraint(
            "(kind = 'processed' AND canonical_source_record IS NULL AND total_amount IS NOT NULL "
            "AND total_amount > 0 AND total_amount <= 21474836469978525163.53 "
            "AND scale(trim_scale(total_amount)) <= 2) OR "
            "(kind IN ('duplicate', 'conflict') AND total_amount IS NULL "
            "AND canonical_source_record IS NOT NULL AND canonical_source_record < source_record)",
            name="ck_etl_outcome_state",
        ),
    )
    op.create_index(
        "ix_etl_outcome_run_kind_record", "etl_sales_outcomes", ["run_id", "kind", "source_record"]
    )


def downgrade() -> None:
    op.drop_table("etl_sales_outcomes")
    op.drop_table("etl_executions")
