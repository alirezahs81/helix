"""FastAPI application factory.

``create_app`` wires the full Helix runtime (event store, idempotency store,
command/query buses, projections, observability) for a given domain
definition and returns a ready-to-serve FastAPI application. The default
deployment uses the Bank Account example domain.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

from fastapi import FastAPI

from helix.api.dependencies import HelixContext
from helix.api.errors import register_exception_handlers
from helix.api.routes import build_router
from helix.application.command_handlers import CommandBus
from helix.application.query_handlers import EventHistoryService, QueryBus, TemporalQueryService
from helix.config import Settings
from helix.domain.aggregates import AggregateRoot
from helix.domain.commands import Command
from helix.domain.events import EventRegistry
from helix.infrastructure.event_store import InMemoryEventStore
from helix.infrastructure.projections import Projection, ProjectionRunner
from helix.infrastructure.redis import IdempotencyStore, InMemoryIdempotencyStore
from helix.observability.logging import configure_logging, get_logger

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncEngine

logger = get_logger(__name__)


def create_app(
    settings: Settings,
    *,
    event_store: Any | None = None,
    idempotency_store: IdempotencyStore | None = None,
    registry: EventRegistry | None = None,
    aggregates: list[type[AggregateRoot]] | None = None,
    commands: list[type[Command]] | None = None,
    projections: list[Projection] | None = None,
    engine: Any | None = None,
    extra_routers: list[Any] | None = None,
) -> FastAPI:
    """Create a FastAPI application wired to a Helix domain.

    Args:
        settings: Runtime settings.
        event_store: Event store to use; defaults to an in-memory store
            (production deployments should pass a ``PostgresEventStore``).
        idempotency_store: Idempotency store; defaults to in-memory.
        registry: Event registry; created empty when omitted.
        aggregates: Aggregate classes for temporal queries.
        commands: Command classes registrable through ``POST /commands``.
        projections: Projections served through the projection endpoints.
        engine: SQLAlchemy engine for projection checkpoints (in-memory
            default when omitted).
        extra_routers: Additional domain-specific routers to mount.

    Returns:
        The configured FastAPI application.
    """
    configure_logging(settings.log_level, settings.log_format)
    if settings.otel_enabled:
        from helix.observability.tracing import configure_tracing

        configure_tracing(
            service_name=settings.app_name,
            otlp_endpoint=settings.otel_endpoint,
            sample_ratio=settings.otel_sample_ratio,
        )

    registry = registry or EventRegistry()
    store = event_store or InMemoryEventStore(registry)
    idempotency = idempotency_store or InMemoryIdempotencyStore()

    command_bus = CommandBus(store, idempotency, registry)
    query_bus = QueryBus()
    history = EventHistoryService(store)
    temporal = TemporalQueryService(store, {a.aggregate_type: a for a in (aggregates or [])})
    projection_runner = ProjectionRunner(
        store, list(projections or []), cast("AsyncEngine", engine), batch_size=500
    )

    context = HelixContext(
        settings=settings,
        event_store=store,
        idempotency_store=idempotency,
        command_bus=command_bus,
        query_bus=query_bus,
        history=history,
        temporal=temporal,
        projections=projection_runner,
        command_classes={c.__name__: c for c in (commands or [])},
    )
    command_bus.on_events(context.broadcast_event)

    app = FastAPI(
        title=settings.app_name,
        description="Event-Sourced CQRS platform",
        version="0.1.0",
        docs_url="/docs",
    )
    app.state.helix = context
    register_exception_handlers(app)
    app.include_router(build_router(settings))
    for router in extra_routers or []:
        app.include_router(router)

    @app.on_event("startup")
    async def _startup() -> None:
        """Catch up projections on startup."""
        applied = await projection_runner.catch_up()
        logger.info("projections caught up on startup", applied=applied)

    return app


# Default ASGI application for `make run` / docker (in-memory stores).
# Production deployments should build a custom app via ``create_app`` (or
# ``bank_account.app.build_bank_app``) wired to PostgreSQL and Redis.
app = create_app(Settings())
