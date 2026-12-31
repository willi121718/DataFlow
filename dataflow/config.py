from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        hide_input_in_errors=True,
        str_strip_whitespace=True,
    )

    app_name: str = Field(default="DataFlow", min_length=1)
    app_version: str = Field(default="1.0.0", min_length=1)
    database_url: SecretStr | None = None
    ingestion_max_upload_bytes: int = Field(default=10 * 1024 * 1024, gt=0)
    ingestion_max_records: int = Field(default=10_000, gt=0)
    ingestion_excel_max_expanded_bytes: int = Field(default=40 * 1024 * 1024, gt=0)
    ingestion_max_response_bytes: int = Field(default=10 * 1024 * 1024, gt=0)
    ingestion_api_timeout_seconds: float = Field(default=10, gt=0, allow_inf_nan=False)
    ingestion_api_sources: dict[str, str] = Field(default_factory=dict, repr=False)
    ingestion_allow_loopback_sources: bool = False

    @field_validator("database_url")
    @classmethod
    def validate_database_url(cls, value: SecretStr | None) -> SecretStr | None:
        if value is None:
            return None

        message = "Use a postgresql+psycopg DATABASE_URL with a user, host, and database name."
        try:
            url = make_url(value.get_secret_value())
        except (ArgumentError, ValueError):
            raise ValueError(message) from None
        if url.drivername != "postgresql+psycopg" or not (
            url.username and url.host and url.database
        ):
            raise ValueError(message)
        return value
