"""Application configuration via pydantic-settings.

Values come from environment variables (optionally from a ``.env`` file) and
are prefixed with ``HELIX_``. All settings are validated at startup so a
misconfigured deployment fails fast.
"""

from __future__ import annotations

from enum import StrEnum

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class LogFormat(StrEnum):
    """Supported log output formats."""

    CONSOLE = "console"
    JSON = "json"


class Settings(BaseSettings):
    """Helix runtime settings.

    Attributes:
        app_name: Service name used in logs, traces and metrics.
        environment: Deployment environment (dev/staging/prod).
        log_level: Minimum log level.
        log_format: Console or JSON log output.
        database_url: PostgreSQL DSN (async driver).
        db_pool_size: SQLAlchemy pool size.
        db_max_overflow: SQLAlchemy pool overflow.
        redis_url: Redis connection URL.
        snapshot_interval: Events per aggregate before a snapshot is written.
        otel_enabled: Enable OpenTelemetry tracing.
        otel_endpoint: OTLP/HTTP endpoint for span export.
        otel_sample_ratio: Root span sampling ratio.
        metrics_enabled: Expose the Prometheus ``/metrics`` endpoint.
        api_host: Bind host for uvicorn.
        api_port: Bind port for uvicorn.
        api_workers: Uvicorn worker count.
        cors_origins: Allowed CORS origins.
    """

    model_config = SettingsConfigDict(
        env_prefix="HELIX_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "helix"
    environment: str = "dev"
    log_level: str = "INFO"
    log_format: LogFormat = LogFormat.CONSOLE

    database_url: str = "postgresql+asyncpg://helix:helix@localhost:5432/helix"
    db_pool_size: int = 10
    db_max_overflow: int = 5

    redis_url: str = "redis://localhost:6379/0"

    snapshot_interval: int = Field(default=100, ge=1)

    otel_enabled: bool = False
    otel_endpoint: str | None = None
    otel_sample_ratio: float = Field(default=1.0, ge=0.0, le=1.0)
    metrics_enabled: bool = True

    api_host: str = "0.0.0.0"
    api_port: int = Field(default=8000, ge=1, le=65535)
    api_workers: int = Field(default=1, ge=1)
    cors_origins: list[str] = Field(default_factory=lambda: ["*"])

    @field_validator("log_level")
    @classmethod
    def _validate_log_level(cls, value: str) -> str:
        """Ensure the log level is a recognised stdlib level.

        Args:
            value: Candidate log level.

        Returns:
            The upper-cased log level.

        Raises:
            ValueError: If the level name is unknown.
        """

        upper = value.upper()
        if upper not in {"CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG", "NOTSET"}:
            msg = f"Unknown log level {value!r}"
            raise ValueError(msg)
        return upper

    def is_production(self) -> bool:
        """Return ``True`` when running in the production environment.

        Returns:
            ``True`` if ``environment == 'prod'``.
        """
        return self.environment == "prod"
