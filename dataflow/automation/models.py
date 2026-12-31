from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.orm import Mapped, mapped_column

from dataflow.database import Base
from dataflow.etl.models import ETLExecution
from dataflow.ingestion.models import IngestionRun


class Job(Base):
    __tablename__ = "automation_jobs"
    __table_args__ = (
        CheckConstraint(
            "(pipeline_type = 'existing_etl' AND source_ingestion_id IS NOT NULL AND source_name IS NULL) "
            "OR (pipeline_type = 'rest_etl' AND source_ingestion_id IS NULL AND source_name IS NOT NULL)",
            name="ck_automation_source",
        ),
        CheckConstraint("interval_seconds > 0", name="ck_automation_interval"),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(String(100))
    pipeline_type: Mapped[str] = mapped_column(String(16))
    source_ingestion_id: Mapped[UUID | None] = mapped_column(ForeignKey(IngestionRun.id))
    source_name: Mapped[str | None] = mapped_column(String(64))
    interval_seconds: Mapped[int]
    enabled: Mapped[bool]
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class PipelineExecution(Base):
    __tablename__ = "pipeline_executions"
    __table_args__ = (
        UniqueConstraint("retry_of_id", name="uq_pipeline_retry_of"),
        CheckConstraint("trigger_type IN ('manual', 'scheduled')", name="ck_pipeline_trigger"),
        CheckConstraint(
            "max_attempts BETWEEN 1 AND 10 AND attempt_count BETWEEN 0 AND max_attempts",
            name="ck_pipeline_attempt_budget",
        ),
        CheckConstraint(
            "status IN ('running', 'retry_wait', 'completed', 'failed') AND "
            "((status IN ('completed', 'failed')) = (finished_at IS NOT NULL)) AND "
            "((status = 'retry_wait') = (next_attempt_at IS NOT NULL))",
            name="ck_pipeline_state",
        ),
        CheckConstraint(
            "(etl_execution_id IS NULL OR ingestion_id IS NOT NULL) AND "
            "(status <> 'completed' OR etl_execution_id IS NOT NULL)",
            name="ck_pipeline_stage_lineage",
        ),
        ForeignKeyConstraint(
            ("etl_execution_id", "ingestion_id"),
            (ETLExecution.id, ETLExecution.ingestion_id),
            name="fk_pipeline_etl_lineage",
        ),
        Index(
            "uq_pipeline_active_job",
            "job_id",
            unique=True,
            postgresql_where=text("status IN ('running', 'retry_wait')"),
        ),
        Index("ix_pipeline_job_started_id", "job_id", "started_at", "id"),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    job_id: Mapped[UUID] = mapped_column(ForeignKey(Job.id))
    retry_of_id: Mapped[UUID | None] = mapped_column(ForeignKey("pipeline_executions.id"))
    trigger_type: Mapped[str] = mapped_column(String(16))
    status: Mapped[str] = mapped_column(String(16))
    attempt_count: Mapped[int]
    max_attempts: Mapped[int]
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    next_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    ingestion_id: Mapped[UUID | None] = mapped_column(ForeignKey(IngestionRun.id))
    etl_execution_id: Mapped[UUID | None]
    retryable: Mapped[bool]
    error_code: Mapped[str | None] = mapped_column(String(64))
    error_detail: Mapped[str | None] = mapped_column(String(512))


class Attempt(Base):
    __tablename__ = "pipeline_attempts"
    __table_args__ = (
        CheckConstraint("number BETWEEN 1 AND 10", name="ck_pipeline_attempt_number"),
        CheckConstraint(
            "status IN ('running', 'completed', 'failed') AND "
            "((status = 'running') = (finished_at IS NULL))",
            name="ck_pipeline_attempt_state",
        ),
    )

    execution_id: Mapped[UUID] = mapped_column(ForeignKey(PipelineExecution.id), primary_key=True)
    number: Mapped[int] = mapped_column(primary_key=True)
    status: Mapped[str] = mapped_column(String(16))
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    ingestion_id: Mapped[UUID | None] = mapped_column(ForeignKey(IngestionRun.id))
    etl_execution_id: Mapped[UUID | None] = mapped_column(ForeignKey(ETLExecution.id))
    retryable: Mapped[bool]
    error_code: Mapped[str | None] = mapped_column(String(64))
    error_detail: Mapped[str | None] = mapped_column(String(512))
