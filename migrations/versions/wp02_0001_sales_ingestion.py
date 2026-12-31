"""Create the sales ingestion tables."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "wp02_0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "ingestion_datasets",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("source_type", sa.String(8), nullable=False),
        sa.Column("source_name", sa.String(64)),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.CheckConstraint(
            "source_type IN ('csv', 'excel', 'api')", name="ck_ingestion_source_type"
        ),
    )
    op.create_table(
        "ingestion_runs",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("dataset_id", sa.Uuid(), sa.ForeignKey("ingestion_datasets.id"), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("total_records", sa.Integer()),
        sa.Column("valid_records", sa.Integer(), nullable=False),
        sa.Column("rejected_records", sa.Integer(), nullable=False),
        sa.Column("error_code", sa.String(64)),
        sa.Column("error_detail", sa.String(512)),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.CheckConstraint(
            "status IN ('processing', 'completed', 'failed')", name="ck_ingestion_status"
        ),
        sa.CheckConstraint(
            "valid_records >= 0 AND rejected_records >= 0 AND "
            "((status = 'completed' AND total_records > 0 AND total_records IS NOT NULL "
            "AND total_records = valid_records + rejected_records) OR "
            "(status <> 'completed' AND total_records IS NULL "
            "AND valid_records = 0 AND rejected_records = 0))",
            name="ck_ingestion_counts",
        ),
        sa.CheckConstraint(
            "(status = 'processing') = (finished_at IS NULL)", name="ck_ingestion_finished"
        ),
        sa.CheckConstraint(
            "(status = 'failed' AND error_code IS NOT NULL AND error_detail IS NOT NULL) OR "
            "(status <> 'failed' AND error_code IS NULL AND error_detail IS NULL)",
            name="ck_ingestion_failure",
        ),
    )
    op.create_index("ix_ingestion_runs_dataset_id", "ingestion_runs", ["dataset_id"])
    op.create_index("ix_ingestion_runs_created_id", "ingestion_runs", ["created_at", "id"])
    op.create_table(
        "ingestion_validated_records",
        sa.Column("ingestion_id", sa.Uuid(), sa.ForeignKey("ingestion_runs.id"), primary_key=True),
        sa.Column("source_record", sa.Integer(), primary_key=True),
        sa.Column("transaction_id", sa.String(128), nullable=False),
        sa.Column("product", sa.String(256), nullable=False),
        sa.Column("quantity", sa.Integer(), nullable=False),
        sa.Column("price", sa.Numeric(), nullable=False),
        sa.CheckConstraint("source_record > 0", name="ck_validated_source_record"),
        sa.CheckConstraint("quantity > 0", name="ck_validated_quantity"),
        sa.CheckConstraint(
            "price > 0 AND price <= 9999999999.99 AND scale(trim_scale(price)) <= 2",
            name="ck_validated_price",
        ),
    )
    op.create_table(
        "ingestion_rejected_records",
        sa.Column("ingestion_id", sa.Uuid(), sa.ForeignKey("ingestion_runs.id"), primary_key=True),
        sa.Column("source_record", sa.Integer(), primary_key=True),
        sa.Column("original_payload", postgresql.JSONB(), nullable=False),
        sa.Column("error_code", sa.String(64), nullable=False),
        sa.Column("error_detail", sa.String(512), nullable=False),
        sa.CheckConstraint("source_record > 0", name="ck_rejected_source_record"),
    )


def downgrade() -> None:
    op.drop_table("ingestion_rejected_records")
    op.drop_table("ingestion_validated_records")
    op.drop_table("ingestion_runs")
    op.drop_table("ingestion_datasets")
