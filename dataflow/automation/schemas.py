from datetime import UTC, datetime
from typing import Literal, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_serializer, model_validator

type PipelineType = Literal["existing_etl", "rest_etl"]
type TriggerType = Literal["manual", "scheduled"]


class JobProblem(Exception):
    def __init__(self, status: int, code: str, detail: str) -> None:
        super().__init__(detail)
        self.status = status
        self.code = code
        self.detail = detail


class JobCreate(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    name: str = Field(min_length=1, max_length=100)
    pipeline_type: PipelineType
    source_ingestion_id: UUID | None = None
    source_name: str | None = Field(default=None, pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$")
    interval_seconds: int = Field(ge=1, le=31_536_000, strict=True)
    enabled: bool = True


class JobPatch(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    name: str | None = Field(default=None, min_length=1, max_length=100)
    interval_seconds: int | None = Field(default=None, ge=1, le=31_536_000, strict=True)
    enabled: bool | None = None

    @model_validator(mode="after")
    def reject_null_edits(self) -> Self:
        if any(getattr(self, field) is None for field in self.model_fields_set):
            raise ValueError("Job updates require a value.")
        return self


class TimestampView(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    @field_serializer(
        "created_at",
        "updated_at",
        "started_at",
        "finished_at",
        "next_attempt_at",
        check_fields=False,
        when_used="json",
    )
    def utc_time(self, value: datetime | None) -> datetime | None:
        return value.astimezone(UTC) if value is not None else None


class JobView(JobCreate, TimestampView):
    id: UUID
    created_at: datetime
    updated_at: datetime


class AttemptView(TimestampView):
    number: int
    status: str
    started_at: datetime
    finished_at: datetime | None
    ingestion_id: UUID | None
    etl_execution_id: UUID | None
    retryable: bool
    error_code: str | None
    error_detail: str | None


class ExecutionView(TimestampView):
    id: UUID
    job_id: UUID
    retry_of_id: UUID | None
    trigger_type: TriggerType
    status: Literal["running", "retry_wait", "completed", "failed"]
    attempt_count: int
    max_attempts: int
    started_at: datetime
    finished_at: datetime | None
    next_attempt_at: datetime | None
    ingestion_id: UUID | None
    etl_execution_id: UUID | None
    retryable: bool
    error_code: str | None
    error_detail: str | None


class ExecutionDetail(ExecutionView):
    attempts: list[AttemptView]
