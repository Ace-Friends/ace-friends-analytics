from typing import Literal

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="ANALYTICS_",
        env_file=".env",
        env_file_encoding="utf-8",
        env_ignore_empty=True,
        extra="ignore",
    )

    revision: str = "local"
    color: Literal["blue", "green", "local"] = "local"
    host: str = "127.0.0.1"
    port: int = Field(default=15700, ge=1, le=65535)
    log_level: Literal["critical", "error", "warning", "info", "debug", "trace"] = "info"
    kafka_bootstrap_servers: str | None = None
    kafka_topic: str = "ace.product-events.v1"
    kafka_group_id: str = "ace-analytics-clickhouse-v1"
    ingestion_token: SecretStr | None = None
    report_token: SecretStr | None = None
    auth_api_url: str | None = None
    auth_service_token: SecretStr | None = None
    session_secret: SecretStr | None = None
    cors_origins: list[str] = Field(default_factory=list)
    clickhouse_host: str | None = None
    clickhouse_port: int | None = Field(default=None, ge=1, le=65535)
    clickhouse_database: str = "analytics"
    clickhouse_user: str = "analytics"
    clickhouse_password: SecretStr | None = None
    clickhouse_secure: bool = False


settings = Settings()
