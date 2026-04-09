from functools import lru_cache
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    env: str = Field(default="dev", alias="ENV")
    log_level: str = Field(default="INFO", alias="LOG_LEVEL")
    database_url: str = Field(alias="DATABASE_URL")

    platform_api_base_url: str = Field(alias="PLATFORM_API_BASE_URL")
    solidia_project_api_base_url: str = Field(alias="SOLIDIA_PROJECT_API_BASE_URL")
    advisor_report_api_base_url: str = Field(alias="ADVISOR_REPORT_API_BASE_URL")
    kpis_scoring_api_base_url: str = Field(alias="KPIS_SCORING_API_BASE_URL")
    interpreter_api_base_url: str = Field(alias="INTERPRETER_API_BASE_URL")
    clickup_base_url: str = Field(alias="CLICKUP_BASE_URL")

    platform_api_token: str = Field(default="", alias="PLATFORM_API_TOKEN")
    solidia_project_api_token: str = Field(default="", alias="SOLIDIA_PROJECT_API_TOKEN")
    advisor_report_api_token: str = Field(default="", alias="ADVISOR_REPORT_API_TOKEN")
    kpis_scoring_api_token: str = Field(default="", alias="KPIS_SCORING_API_TOKEN")
    interpreter_api_token: str = Field(default="", alias="INTERPRETER_API_TOKEN")
    clickup_api_token: str = Field(default="", alias="CLICKUP_API_TOKEN")

    http_timeout_seconds: int = Field(default=30, alias="HTTP_TIMEOUT_SECONDS")
    poll_interval_seconds: int = Field(default=10, alias="POLL_INTERVAL_SECONDS")
    poll_max_attempts: int = Field(default=30, alias="POLL_MAX_ATTEMPTS")


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
