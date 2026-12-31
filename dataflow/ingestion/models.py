from datetime import datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Index, Numeric, String, func
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column, relationship

from dataflow.database import Base


class Dataset(Base):
    __tablename__ = "ingestion_datasets"
    __table_args__ = (
        CheckConstraint("source_type IN ('csv', 'excel', 'api')", name="ck_ingestion_source_type"),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    source_type: Mapped[str] = mapped_column(String(8))
    source_name: Mapped[str | None] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class IngestionRun(Base):
    __tablename__ = "ingestion_runs"
    __table_args__ = (
        CheckConstraint(
            "status IN ('processing', 'completed', 'failed')", name="ck_ingestion_status"
        ),
        CheckConstraint(
            "valid_records >= 0 AND rejected_records >= 0 AND "
            "((status = 'completed' AND total_records > 0 AND total_records IS NOT NULL "
            "AND total_records = valid_records + rejected_records) OR "
            "(status <> 'completed' AND total_records IS NULL "
            "AND valid_records = 0 AND rejected_records = 0))",
            name="ck_ingestion_counts",
        ),
        CheckConstraint(
            "(status = 'processing') = (finished_at IS NULL)", name="ck_ingestion_finished"
        ),
        CheckConstraint(
            "(status = 'failed' AND error_code IS NOT NULL AND error_detail IS NOT NULL) OR "
            "(status <> 'failed' AND error_code IS NULL AND error_detail IS NULL)",
            name="ck_ingestion_failure",
        ),
        Index("ix_ingestion_runs_created_id", "created_at", "id"),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    dataset_id: Mapped[UUID] = mapped_column(ForeignKey(Dataset.id), index=True)
    dataset: Mapped[Dataset] = relationship(lazy="joined")
    status: Mapped[str] = mapped_column(String(16))
    total_records: Mapped[int | None]
    valid_records: Mapped[int]
    rejected_records: Mapped[int]
    error_code: Mapped[str | None] = mapped_column(String(64))
    error_detail: Mapped[str | None] = mapped_column(String(512))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    @property
    def source_type(self) -> str:
        return self.dataset.source_type

    @property
    def source_name(self) -> str | None:
        return self.dataset.source_name


class ValidatedRecord(Base):
    __tablename__ = "ingestion_validated_records"
    __table_args__ = (
        CheckConstraint("source_record > 0", name="ck_validated_source_record"),
        CheckConstraint("quantity > 0", name="ck_validated_quantity"),
        CheckConstraint(
            "price > 0 AND price <= 9999999999.99 AND scale(trim_scale(price)) <= 2",
            name="ck_validated_price",
        ),
    )

    ingestion_id: Mapped[UUID] = mapped_column(ForeignKey(IngestionRun.id), primary_key=True)
    source_record: Mapped[int] = mapped_column(primary_key=True)
    transaction_id: Mapped[str] = mapped_column(String(128))
    product: Mapped[str] = mapped_column(String(256))
    quantity: Mapped[int]
    price: Mapped[Decimal] = mapped_column(Numeric)


class RejectedRecord(Base):
    __tablename__ = "ingestion_rejected_records"
    __table_args__ = (CheckConstraint("source_record > 0", name="ck_rejected_source_record"),)

    ingestion_id: Mapped[UUID] = mapped_column(ForeignKey(IngestionRun.id), primary_key=True)
    source_record: Mapped[int] = mapped_column(primary_key=True)
    original_payload: Mapped[object] = mapped_column(JSONB, nullable=False)
    error_code: Mapped[str] = mapped_column(String(64))
    error_detail: Mapped[str] = mapped_column(String(512))
