"""FastAPI dependency accessors for the Helix application context."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from fastapi import Request

from helix.application.command_handlers import CommandBus
from helix.application.query_handlers import EventHistoryService, QueryBus, TemporalQueryService
from helix.config import Settings
from helix.domain.commands import Command
from helix.infrastructure.event_store import EventStore
from helix.infrastructure.projections import ProjectionRunner
from helix.infrastructure.redis import IdempotencyStore
from helix.observability.logging import get_logger

logger = get_logger(__name__)


@dataclass
class HelixContext:
    """Everything an API instance needs, wired once at startup.

    Attributes:
        settings: Runtime settings.
        event_store: The event store.
        idempotency_store: Command idempotency storage.
        command_bus: The command bus.
        query_bus: The query bus.
        history: Event history service.
        temporal: Temporal (point-in-time) query service.
        projections: Projection runner.
        broadcast: Registered WebSocket broadcast callbacks.
    """

    settings: Settings
    event_store: EventStore
    idempotency_store: IdempotencyStore
    command_bus: CommandBus
    query_bus: QueryBus
    history: EventHistoryService
    temporal: TemporalQueryService
    projections: ProjectionRunner
    command_classes: dict[str, type[Command]] = field(default_factory=dict)
    broadcast: list[Callable[[dict[str, Any]], Awaitable[None]]] = field(default_factory=list)

    async def broadcast_event(self, envelope: Any) -> None:
        """Fan an appended event out to all connected WebSocket clients.

        Args:
            envelope: The appended event envelope.
        """
        doc: dict[str, Any] = {
            "stream_id": envelope.stream_id,
            "global_position": envelope.global_position,
            "version": envelope.version,
            "event": envelope.event.model_dump(mode="json"),
        }
        for callback in list(self.broadcast):
            try:
                await callback(doc)
            except Exception as exc:  # pragma: no cover - transport level
                logger.warning("websocket broadcast failed", error=str(exc))


def get_context(request: Request) -> HelixContext:
    """FastAPI dependency returning the application context.

    Args:
        request: The incoming request.

    Returns:
        The context stored on ``app.state``.
    """
    context: HelixContext = request.app.state.helix
    return context


def get_command_bus(context: HelixContext) -> CommandBus:
    """Dependency for the command bus.

    Args:
        context: The Helix application context.

    Returns:
        The command bus.
    """
    return context.command_bus


def get_query_bus(context: HelixContext) -> QueryBus:
    """Dependency for the query bus.

    Args:
        context: The Helix application context.

    Returns:
        The query bus.
    """
    return context.query_bus
