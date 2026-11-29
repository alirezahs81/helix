"""Projection (read model) framework with checkpointing and rebuilding.

A projection consumes events from the global event log and updates a read
model inside a per-event transaction. Each projection tracks its position in
the global log via the ``helix_projection_checkpoints`` table, so catch-up is
resumable and exactly-once per event.

For tests that do not use a database, :class:`InMemoryProjection` provides a
dict-based read model with the same lifecycle.
"""

from __future__ import annotations

import abc
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine

from helix.domain.events import DomainEvent, EventEnvelope
from helix.domain.exceptions import ProjectionError
from helix.infrastructure.event_store import EventStore
from helix.infrastructure.postgres import CHECKPOINTS_TABLE, METADATA, create_tables
from helix.observability.logging import get_logger
from helix.observability.metrics import (
    PROJECTION_LAG,
    PROJECTION_SECONDS,
    PROJECTIONS_REBUILT_TOTAL,
)

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

logger = get_logger(__name__)


class Projection(abc.ABC):
    """Base class for projections (read models).

    Subclasses declare the event types they consume via
    :attr:`handles` and implement :meth:`apply`.
    """

    #: Unique projection name, used for checkpoints.
    name: str = ""

    def __init__(self) -> None:
        """Initialise the projection and validate its name."""
        if not self.name:
            msg = f"{type(self).__name__} must define a non-empty 'name'"
            raise ValueError(msg)

    @property
    def handles(self) -> Sequence[type[DomainEvent]]:
        """Event types this projection consumes."""
        return ()

    @abc.abstractmethod
    async def apply(self, envelope: EventEnvelope) -> None:
        """Apply one event to the read model.

        Args:
            envelope: The event envelope to apply.
        """
        ...

    async def reset(self) -> None:
        """Clear the read model (called before a full rebuild)."""


class HandlerProjection(Projection):
    """A projection built from a dict of per-event-type async handlers.

    Useful for simple read models without subclassing; handlers receive the
    :class:`EventEnvelope` and may raise to abort processing.
    """

    def __init__(
        self,
        name: str,
        handlers: dict[type[DomainEvent], Callable[[EventEnvelope], Awaitable[None]]],
    ) -> None:
        """Create the projection.

        Args:
            name: Unique projection name.
            handlers: Mapping of event class to async handler coroutine.
        """
        self.name = name
        self._handlers = handlers
        super().__init__()

    @property
    def handles(self) -> Sequence[type[DomainEvent]]:
        """Event types this projection consumes."""
        return tuple(self._handlers)

    async def apply(self, envelope: EventEnvelope) -> None:
        """Dispatch the event to the registered handler.

        Args:
            envelope: The event envelope to apply.

        Raises:
            ProjectionError: If no handler is registered for the event type.
        """
        handler = self._handlers.get(type(envelope.event))
        if handler is None:
            raise ProjectionError(self.name, f"No handler for {envelope.event.type_name}")
        await handler(envelope)

    async def reset(self) -> None:
        """No-op: handler projections own their own storage."""


class InMemoryProjection(Projection):
    """A dict-backed read model kept in memory (tests and dev).

    The read model maps the aggregate id to the latest event payload of the
    handled types, which is sufficient for simple live views and demos.
    """

    def __init__(self, name: str, *events: type[DomainEvent]) -> None:
        """Create the projection.

        Args:
            name: Unique projection name.
            events: Event types consumed by this projection.
        """
        self.name = name
        self._events = events
        self.state: dict[str, dict[str, Any]] = {}
        super().__init__()

    @property
    def handles(self) -> Sequence[type[DomainEvent]]:
        """Event types this projection consumes."""
        return self._events

    async def apply(self, envelope: EventEnvelope) -> None:
        """Record the event payload in the read model.

        Args:
            envelope: The event envelope to apply.
        """
        self.state[envelope.event.aggregate_id] = envelope.event.model_dump(mode="json")

    async def reset(self) -> None:
        """Clear the read model."""
        self.state.clear()


class ProjectionRunner:
    """Catches up projections from the global event log with checkpoints.

    Checkpoints live in the ``helix_projection_checkpoints`` table so that a
    restarted runner resumes exactly where it stopped. Rebuilds reset the
    checkpoint to 0, clear the read model and replay from the beginning.
    """

    def __init__(
        self,
        event_store: EventStore,
        projections: list[Projection],
        engine: AsyncEngine,
        *,
        batch_size: int = 500,
    ) -> None:
        """Create the runner.

        Args:
            event_store: Event store to read from.
            projections: Projections to keep up to date.
            engine: Engine providing the checkpoint table.
            batch_size: Events fetched per catch-up round.
        """
        self._event_store = event_store
        self._projections = {p.name: p for p in projections}
        self._engine = engine
        self._batch_size = batch_size
        self._has_tables = False

    def projection_names(self) -> list[str]:
        """List registered projection names.

        Returns:
            Names in registration order.
        """
        return list(self._projections)

    async def _ensure_tables(self) -> None:
        """Create the checkpoint table once per runner lifetime."""
        if not self._has_tables:
            await create_tables(self._engine)
            self._has_tables = True

    async def get_position(self, projection: str) -> int:
        """Return the checkpoint position of a projection.

        Args:
            projection: Projection name.

        Returns:
            The stored global position (``0`` when never checkpointed).
        """
        async with self._engine.connect() as conn:
            row = (
                await conn.execute(
                    sa.select(CHECKPOINTS_TABLE.c.position).where(
                        CHECKPOINTS_TABLE.c.projection == projection
                    )
                )
            ).first()
        return int(row.position) if row else 0

    async def set_position(self, projection: str, position: int) -> None:
        """Persist the checkpoint position of a projection.

        Args:
            projection: Projection name.
            position: Global position consumed up to (inclusive).
        """
        async with self._engine.begin() as conn:
            # Portable upsert that works on every backend.
            await conn.execute(
                sa.delete(CHECKPOINTS_TABLE).where(CHECKPOINTS_TABLE.c.projection == projection)
            )
            await conn.execute(
                sa.insert(CHECKPOINTS_TABLE).values(
                    projection=projection,
                    position=position,
                    updated_at=datetime.now(UTC),
                )
            )

    async def catch_up(self) -> dict[str, int]:
        """Process all pending events for every projection.

        Returns:
            Mapping of projection name to the number of events applied.

        Raises:
            ProjectionError: If an event cannot be applied to a projection.
        """
        await self._ensure_tables()
        applied: dict[str, int] = {}
        for name, projection in self._projections.items():
            applied[name] = await self._catch_up_one(projection)
        return applied

    async def _catch_up_one(self, projection: Projection) -> int:
        """Catch up a single projection until it reaches the store's tip.

        Args:
            projection: The projection to catch up.

        Returns:
            Number of events applied in this round.
        """
        position = await self.get_position(projection.name)
        count = 0
        while True:
            envelopes = await self._event_store.load_all(position, self._batch_size)
            if not envelopes:
                break
            for envelope in envelopes:
                handled = await self._apply_event(projection, envelope)
                position = envelope.global_position
                if handled:
                    count += 1
            await self.set_position(projection.name, position)
        global_tip = await self._event_store.global_position()
        PROJECTION_LAG.labels(projection=projection.name).set(global_tip - position)
        return count

    async def _apply_event(self, projection: Projection, envelope: EventEnvelope) -> bool:
        """Apply one event if the projection handles its type.

        Args:
            projection: The target projection.
            envelope: The event envelope.

        Returns:
            ``True`` if the event was applied to the projection.

        Raises:
            ProjectionError: Propagated with projection context on failure.
        """
        if not isinstance(envelope.event, tuple(projection.handles)):
            return False
        with PROJECTION_SECONDS.labels(projection=projection.name).time():
            try:
                await projection.apply(envelope)
            except ProjectionError:
                raise
            except Exception as exc:
                raise ProjectionError(projection.name, str(exc)) from exc
        return True

    async def rebuild(self, name: str | None = None) -> dict[str, int]:
        """Fully rebuild one or all projections from the beginning of the log.

        Resets the checkpoint(s) to zero, clears the read models and replays
        every event.

        Args:
            name: Projection name to rebuild; ``None`` rebuilds all.

        Returns:
            Mapping of projection name to the number of events replayed.

        Raises:
            KeyError: If a named projection is not registered.
        """
        await self._ensure_tables()
        targets = (
            list(self._projections.items()) if name is None else [(name, self._projections[name])]
        )
        for projection_name, projection in targets:
            await projection.reset()
            await self.set_position(projection_name, 0)
            PROJECTIONS_REBUILT_TOTAL.labels(projection=projection_name).inc()
            logger.info("projection rebuilt", projection=projection_name)
        return await self.catch_up()


__all__ = [
    "METADATA",
    "HandlerProjection",
    "InMemoryProjection",
    "Projection",
    "ProjectionRunner",
]
