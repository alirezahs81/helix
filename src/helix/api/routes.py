"""HTTP and WebSocket routes.

The routes are transport-agnostic: they operate purely on the HelixContext
(command bus, query bus, temporal service, projections) so the same API
works over any domain built with Helix.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime
from typing import Any

from fastapi import APIRouter, Depends, Response, WebSocket, WebSocketDisconnect
from fastapi import Query as QueryParam

from helix import __version__
from helix.api.dependencies import HelixContext, get_context
from helix.api.schemas import (
    CommandAccepted,
    CommandEnvelope,
    EventDocument,
    HealthReport,
    ProblemDetails,
    TemporalState,
)
from helix.config import Settings
from helix.domain.exceptions import HelixError
from helix.observability.logging import get_logger
from helix.observability.metrics import render_metrics

logger = get_logger(__name__)


def build_router(settings: Settings) -> APIRouter:
    """Build the router with all Helix endpoints.

    Args:
        settings: Runtime settings (environment for the health report).

    Returns:
        The configured API router.
    """
    router = APIRouter()

    @router.get("/health", response_model=HealthReport, tags=["system"])
    async def health() -> HealthReport:
        """Liveness/readiness probe."""
        return HealthReport(status="ok", version=__version__, environment=settings.environment)

    @router.get("/metrics", tags=["system"])
    async def metrics() -> Response:
        """Prometheus metrics endpoint (text exposition format)."""
        return Response(content=render_metrics(), media_type="text/plain; version=0.0.4")

    @router.post(
        "/commands",
        response_model=CommandAccepted,
        responses={409: {"model": ProblemDetails}, 422: {"model": ProblemDetails}},
        tags=["commands"],
    )
    async def submit_command(
        envelope: CommandEnvelope, context: HelixContext = Depends(get_context)
    ) -> CommandAccepted:
        """Dispatch a command by its registered type name.

        The command type must be registered on the application context; the
        payload fields are validated against the command model before
        dispatch. Idempotency is honoured when an ``idempotency_key`` is
        supplied.
        """
        command_cls = context.command_classes.get(envelope.type)
        if command_cls is None:
            raise HelixError(
                f"Unknown command type {envelope.type!r}",
                status=404,
                problem_type="https://helix.dev/errors/unknown-command",
                title="Unknown command",
            ) from None
        fields: dict[str, Any] = dict(envelope.payload)
        fields["aggregate_id"] = envelope.aggregate_id
        if envelope.correlation_id:
            fields["correlation_id"] = uuid.UUID(envelope.correlation_id)
        command = command_cls.model_validate(fields)
        result = await context.command_bus.dispatch(
            command, idempotency_key=envelope.idempotency_key
        )
        return CommandAccepted(**result.to_response())

    @router.get(
        "/streams/{aggregate_type}/{aggregate_id}/events",
        response_model=list[EventDocument],
        tags=["queries"],
    )
    async def stream_history(
        aggregate_type: str,
        aggregate_id: str,
        context: HelixContext = Depends(get_context),
    ) -> list[EventDocument]:
        """Return the full event history of an aggregate stream."""
        history = await context.history.history(aggregate_type, aggregate_id)
        return [EventDocument(**h) for h in history]

    @router.get(
        "/streams/{aggregate_type}/{aggregate_id}/at",
        response_model=TemporalState,
        tags=["queries"],
    )
    async def temporal_state(
        aggregate_type: str,
        aggregate_id: str,
        version: int | None = QueryParam(default=None, ge=1),
        as_of: datetime | None = QueryParam(default=None),
        context: HelixContext = Depends(get_context),
    ) -> TemporalState:
        """Temporal query: aggregate state at a version or point in time.

        Exactly one of ``version`` or ``as_of`` must be provided.
        """
        result = await context.temporal.state_at(
            aggregate_type,
            aggregate_id,
            version=version,
            as_of=as_of,
        )
        return TemporalState(**result)

    @router.get("/projections/{name}/position", response_model=int, tags=["projections"])
    async def projection_position(name: str, context: HelixContext = Depends(get_context)) -> int:
        """Current checkpoint position of a projection in the global log."""
        return await context.projections.get_position(name)

    @router.post("/projections/{name}/rebuild", response_model=int, tags=["projections"])
    async def rebuild_projection(name: str, context: HelixContext = Depends(get_context)) -> int:
        """Rebuild a projection from the beginning of the event log."""
        runner = context.projections
        if name not in runner.projection_names():
            raise HelixError(
                f"Unknown projection {name!r}",
                status=404,
                problem_type="https://helix.dev/errors/unknown-projection",
                title="Unknown projection",
            ) from None
        applied = await runner.rebuild(name)
        return applied.get(name, 0)

    @router.websocket("/ws/events")
    async def events_websocket(websocket: WebSocket) -> None:
        """Stream every appended domain event as JSON to connected clients."""
        context: HelixContext = websocket.app.state.helix
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=256)

        async def push(doc: dict[str, Any]) -> None:
            if not queue.full():
                queue.put_nowait(doc)

        context.broadcast.append(push)
        await websocket.accept()
        try:
            while True:
                doc = await queue.get()
                await websocket.send_json(doc)
        except WebSocketDisconnect:
            pass
        finally:
            if push in context.broadcast:
                context.broadcast.remove(push)

    return router
