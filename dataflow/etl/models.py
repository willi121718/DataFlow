from datetime import datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Numeric,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column, relationship

from dataflow.database import Base
from dataflow.ingestion.models import IngestionRun, ValidatedRecord


class ETLExecution(Base):
    __tablename__ = "etl_executions"
    __table_args__ = (
        UniqueConstraint("id", "ingestion_id", name="uq_etl_execution_lineage"),
        CheckConstraint(
            "(status = 'processing' AND finished_at IS NULL AND quality IS NULL "
            "AND error_code IS NULL AND error_detail IS NULL) OR "
            "(status = 'completed' AND finished_at IS NOT NULL AND quality IS NOT NULL "
            "AND error_code IS NULL AND error_detail IS NULL) OR "
            "(status = 'failed' AND finished_at IS NOT NULL AND quality IS NULL "
            "AND error_code IS NOT NULL AND error_detail IS NOT NULL)",
            name="ck_etl_execution_state",
        ),
        Index(
            "uq_etl_successful_rules",
            "ingestion_id",
            "rules_version",
            unique=True,
            postgresql_where=text("status = 'completed'"),
        ),
        Index("ix_etl_execution_created_id", "created_at", "id"),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    ingestion_id: Mapped[UUID] = mapped_column(ForeignKey(IngestionRun.id), index=True)
    rules_version: Mapped[str] = mapped_column(String(32))
    status: Mapped[str] = mapped_column(String(16))
    quality: Mapped[dict | None] = mapped_column(JSONB(none_as_null=True))
    error_code: Mapped[str | None] = mapped_column(String(64))
    error_detail: Mapped[str | None] = mapped_column(String(512))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class SalesOutcome(Base):
    __tablename__ = "etl_sales_outcomes"
    __table_args__ = (
        ForeignKeyConstraint(
            ("run_id", "ingestion_id"),
            ("etl_executions.id", "etl_executions.ingestion_id"),
            name="fk_etl_outcome_execution",
        ),
        ForeignKeyConstraint(
            ("ingestion_id", "source_record"),
            (
                "ingestion_validated_records.ingestion_id",
                "ingestion_validated_records.source_record",
            ),
            name="fk_etl_outcome_source",
        ),
        ForeignKeyConstraint(
            ("run_id", "canonical_source_record"),
            ("etl_sales_outcomes.run_id", "etl_sales_outcomes.source_record"),
            name="fk_etl_outcome_canonical",
        ),
        CheckConstraint(
            "(kind = 'processed' AND canonical_source_record IS NULL AND total_amount IS NOT NULL "
            "AND total_amount > 0 AND total_amount <= 21474836469978525163.53 "
            "AND scale(trim_scale(total_amount)) <= 2) OR "
            "(kind IN ('duplicate', 'conflict') AND total_amount IS NULL "
            "AND canonical_source_record IS NOT NULL AND canonical_source_record < source_record)",
            name="ck_etl_outcome_state",
        ),
        Index("ix_etl_outcome_run_kind_record", "run_id", "kind", "source_record"),
    )

    run_id: Mapped[UUID] = mapped_column(primary_key=True)
    ingestion_id: Mapped[UUID]
    source_record: Mapped[int] = mapped_column(primary_key=True)
    kind: Mapped[str] = mapped_column(String(16))
    canonical_source_record: Mapped[int | None]
    total_amount: Mapped[Decimal | None] = mapped_column(Numeric)
    source: Mapped[ValidatedRecord] = relationship(viewonly=True, lazy="joined", innerjoin=True)
