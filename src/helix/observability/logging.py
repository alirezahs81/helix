"""Structured logging configuration built on structlog.

Log output is JSON in production and pretty console output in development.
Every record is enriched with correlation identifiers when present.
"""

from __future__ import annotations

import logging
import sys
from typing import Any, cast

import structlog

from helix.config import LogFormat

_SHARED_PROCESSORS: tuple[Any, ...] = (
    structlog.contextvars.merge_contextvars,
    structlog.processors.add_log_level,
    structlog.processors.TimeStamper(fmt="iso", utc=True),
    structlog.processors.StackInfoRenderer(),
)


def configure_logging(
    level: str = "INFO",
    log_format: LogFormat = LogFormat.CONSOLE,
) -> None:
    """Configure structlog and stdlib logging for the whole process.

    Args:
        level: Minimum log level name (e.g. ``INFO``).
        log_format: ``console`` for pretty dev output, ``json`` for machines.
    """
    shared = list(_SHARED_PROCESSORS)
    if log_format is LogFormat.JSON:
        renderer: Any = structlog.processors.JSONRenderer()
    else:
        renderer = structlog.dev.ConsoleRenderer(colors=sys.stderr.isatty())
    shared.append(structlog.processors.format_exc_info)

    structlog.configure(
        processors=[*shared, renderer],
        wrapper_class=structlog.make_filtering_bound_logger(logging.getLevelName(level)),
        logger_factory=structlog.PrintLoggerFactory(file=sys.stderr),
        cache_logger_on_first_use=True,
    )
    # Route stdlib logging through structlog so uvicorn/sqlalchemy logs match.
    stdlib_bridge = structlog.stdlib.ProcessorFormatter(
        processor=renderer,
        foreign_pre_chain=shared,
    )
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(stdlib_bridge)
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(level)


def get_logger(name: str | None = None) -> structlog.stdlib.BoundLogger:
    """Return a structlog logger.

    Args:
        name: Optional logger name used as the ``logger`` bound key.

    Returns:
        A bound structlog logger.
    """
    logger: Any = structlog.get_logger().bind(logger=name) if name else structlog.get_logger()
    return cast("structlog.stdlib.BoundLogger", logger)


def bind_correlation(correlation_id: str | None, causation_id: str | None = None) -> None:
    """Bind correlation identifiers to all subsequent log lines.

    Args:
        correlation_id: The current correlation id, if any.
        causation_id: The current causation id, if any.
    """
    structlog.contextvars.clear_contextvars()
    if correlation_id:
        structlog.contextvars.bind_contextvars(correlation_id=correlation_id)
    if causation_id:
        structlog.contextvars.bind_contextvars(causation_id=causation_id)
