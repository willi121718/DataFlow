from pathlib import Path

import pytest
from pydantic import ValidationError

from dataflow.config import Settings

TEST_SECRET = "synthetic-test-value"


def test_loads_dotenv_and_environment_precedence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("APP_NAME=From file\nAPP_VERSION=2.0.0\n", encoding="utf-8")
    monkeypatch.setenv("APP_NAME", "From environment")
    monkeypatch.delenv("APP_VERSION", raising=False)
    monkeypatch.delenv("DATABASE_URL", raising=False)

    settings = Settings(_env_file=env_file)

    assert settings.app_name == "From environment"
    assert settings.app_version == "2.0.0"
    assert settings.database_url is None


@pytest.mark.parametrize(
    "url",
    [
        "not-a-url",
        "sqlite+pysqlite:///local.db",
        f"postgresql+psycopg2://example:{TEST_SECRET}@localhost/db",
        "postgresql+psycopg://localhost/db",
        "postgresql+psycopg://example@localhost",
    ],
)
def test_rejects_invalid_database_configuration_without_disclosing_input(url: str) -> None:
    with pytest.raises(ValidationError) as error:
        Settings(database_url=url, _env_file=None)
    assert "postgresql+psycopg" in str(error.value)
    assert url not in str(error.value)


def test_masks_configured_database_url(monkeypatch: pytest.MonkeyPatch) -> None:
    url = f"postgresql+psycopg://example:{TEST_SECRET}@localhost/db"
    monkeypatch.setenv("DATABASE_URL", url)

    settings = Settings(_env_file=None)

    assert settings.database_url is not None
    assert settings.database_url.get_secret_value() == url
    assert TEST_SECRET not in repr(settings)


def test_rejects_blank_application_name() -> None:
    with pytest.raises(ValidationError, match="app_name"):
        Settings(app_name="   ", database_url=None, _env_file=None)
