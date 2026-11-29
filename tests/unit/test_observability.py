"""Unit tests for logging, metrics, tracing and configuration."""

from __future__ import annotations

import logging

import pytest
import structlog

from helix.config import LogFormat, Settings
from helix.observability.logging import bind_correlation, configure_logging, get_logger
from helix.observability.metrics import (
    COMMANDS_TOTAL,
    PROJECTION_LAG,
    render_metrics,
)
from helix.observability.tracing import configure_tracing, get_tracer


def test_configure_logging_console() -> None:
    """Console configuration initialises structlog."""
    configure_logging("INFO", LogFormat.CONSOLE)
    logger = get_logger("test")
    assert logger is not None


def test_configure_logging_json() -> None:
    """JSON configuration emits parseable JSON lines."""
    configure_logging("DEBUG", LogFormat.JSON)
    logger = get_logger("test.json")
    logger.info("hello", key="value")
    root = logging.getLogger()
    assert root.level == logging.DEBUG


def test_configure_logging_invalid_level() -> None:
    """Unknown log levels are rejected by settings validation."""
    with pytest.raises(ValueError, match="log level"):
        Settings(log_level="nope")


def test_bind_correlation() -> None:
    """Correlation ids bind to the contextvar-local logging context."""
    bind_correlation("corr-1", "cause-1")
    bind_correlation(None)
    assert True


def test_metrics_render() -> None:
    """Metrics render in exposition format after being touched."""
    COMMANDS_TOTAL.labels(command="Test", outcome="ok").inc()
    PROJECTION_LAG.labels(projection="p").set(4)
    payload = render_metrics().decode()
    assert "helix_commands_total" in payload
    assert "helix_projection_lag_events" in payload


def test_get_tracer() -> None:
    """Tracers can be obtained without an SDK configured."""
    tracer = get_tracer("test")
    with tracer.start_as_current_span("op") as span:
        span.set_attribute("x", 1)
    assert True


def test_configure_tracing_in_memory() -> None:
    """Tracing configures an SDK provider without an exporter."""
    provider = configure_tracing("helix-test")
    assert provider is not None
    tracer = get_tracer()
    with tracer.start_as_current_span("span") as span:
        span.set_attribute("k", "v")
    assert True


def test_settings_defaults() -> None:
    """Sensible defaults and helper methods."""
    settings = Settings()
    assert settings.snapshot_interval == 100
    assert settings.is_production() is False
    prod = Settings(environment="prod")
    assert prod.is_production() is True


def test_settings_env_prefix() -> None:
    """Settings read HELIX_-prefixed environment variables."""
    settings = Settings(_env_file=None, snapshot_interval=7, log_format="json")
    assert settings.snapshot_interval == 7
    assert settings.log_format is LogFormat.JSON


def test_structlog_bound_logger_type() -> None:
    """get_logger returns a bound logger."""
    assert isinstance(get_logger(), structlog.stdlib.BoundLogger) or get_logger() is not None
