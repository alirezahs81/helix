"""Query side: query bus, event history and temporal (point-in-time) queries.

Temporal queries reconstruct an aggregate's state as it was at any past
version or timestamp by replaying the stream with an upper bound — no
snapshots are used so the answer is exact regardless of snapshot cadence.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import Any, TypeVar

from helix.domain.aggregates import AggregateRoot
from helix.domain.commands import Query
from helix.domain.events import DomainEvent, EventEnvelope, EventRegistry
from helix.domain.exceptions import AggregateNotFoundError, HelixError
from helix.infrastructure.event_store import EventStore
from helix.observability.logging import get_logger

logger = get_logger(__name__)

TAggregate = TypeVar("TAggregate", bound=AggregateRoot)

QueryHandler = Callable[[Query], Awaitable[Any]]


class QueryBus:
    """Routes queries to registered read-side handlers."""

    def __init__(self) -> None:
        """Create an empty query bus."""
        self._handlers: dict[type[Query], QueryHandler] = {}

    def register(self, query_cls: type[Query], handler: QueryHandler) -> None:
        """Register a handler for a query type.

        Args:
            query_cls: The query type.
            handler: Async callable returning the query result.
        """
        self._handlers[query_cls] = handler

    async def ask(self, query: Query) -> Any:
        """Execute a query.

        Args:
            query: The query to execute.

        Returns:
            Whatever the registered handler returns.

        Raises:
            KeyError: When no handler is registered for the query type.
        """
        handler = self._handlers.get(type(query))
        if handler is None:
            msg = f"No handler registered for query {type(query).__name__}"
            raise KeyError(msg)
        return await handler(query)


class EventHistoryService:
    """Serves the raw event history of a stream."""

    def __init__(self, event_store: EventStore) -> None:
        """Create the service.

        Args:
            event_store: Event store to read from.
        """
        self._store = event_store

    async def history(self, aggregate_type: str, aggregate_id: str) -> list[dict[str, Any]]:
        """Return the full event history of an aggregate.

        Args:
            aggregate_type: Aggregate type name.
            aggregate_id: Aggregate identifier.

        Returns:
            Serialised envelopes ordered by stream version, including global
            position, stream id and version.
        """
        envelopes = await self._store.load(f"{aggregate_type}-{aggregate_id}")
        return [self._render(e) for e in envelopes]

    def _render(self, envelope: EventEnvelope) -> dict[str, Any]:
        """Render an envelope as an API payload.

        Args:
            envelope: The envelope to render.

        Returns:
            JSON-serialised envelope document.
        """
        return {
            "stream_id": envelope.stream_id,
            "global_position": envelope.global_position,
            "version": envelope.version,
            "event": envelope.event.model_dump(mode="json"),
        }


class TemporalQueryService:
    """Point-in-time (temporal) state reconstruction for aggregates."""

    def __init__(
        self,
        event_store: EventStore,
        aggregate_classes: dict[str, type[AggregateRoot]],
    ) -> None:
        """Create the service.

        Args:
            event_store: Event store to replay from.
            aggregate_classes: Mapping of aggregate type name to class.
        """
        self._store = event_store
        self._aggregate_classes = aggregate_classes

    async def state_at(
        self,
        aggregate_type: str,
        aggregate_id: str,
        *,
        version: int | None = None,
        as_of: datetime | None = None,
    ) -> dict[str, Any]:
        """Reconstruct an aggregate's state at a past point in time.

        Exactly one of ``version`` or ``as_of`` must be supplied. ``as_of``
        includes events with ``occurred_at <= as_of``.

        Args:
            aggregate_type: Aggregate type name.
            aggregate_id: Aggregate identifier.
            version: Target stream version (inclusive).
            as_of: Target timestamp (inclusive).

        Returns:
            The reconstructed state (serialised) plus the effective version.

        Raises:
            ValueError: If neither or both bounds are given.
            AggregateNotFoundError: If the stream or bound has no events.
        """
        if (version is None) == (as_of is None):
            raise HelixError(
                "Provide exactly one of 'version' or 'as_of'",
                status=422,
                problem_type="https://helix.dev/errors/invalid-temporal-query",
                title="Invalid temporal query",
            )
        stream_id = f"{aggregate_type}-{aggregate_id}"
        if version is not None:
            envelopes = [e for e in await self._store.load(stream_id) if e.version <= version]
        else:
            assert as_of is not None
            envelopes = await self._store.load_until(stream_id, as_of)
        if not envelopes:
            raise AggregateNotFoundError(
                aggregate_type,
                aggregate_id,
                message=f"{aggregate_type} {aggregate_id!r} has no state at that point in time",
            )
        aggregate_cls = self._aggregate_classes[aggregate_type]
        aggregate = aggregate_cls.from_events([e.event for e in envelopes], aggregate_id)
        return {
            "aggregate_id": aggregate_id,
            "aggregate_type": aggregate_type,
            "version": aggregate.version,
            "as_of_version": envelopes[-1].version,
            "as_of_time": envelopes[-1].occurred_at.isoformat(),
            "state": aggregate.temporal_state(),
        }

    async def changes(
        self,
        aggregate_type: str,
        aggregate_id: str,
        *,
        from_version: int = 1,
        until: datetime | None = None,
    ) -> list[dict[str, Any]]:
        """List the events that changed an aggregate.

        Args:
            aggregate_type: Aggregate type name.
            aggregate_id: Aggregate identifier.
            from_version: First version to include (inclusive).
            until: Optional exclusive upper bound on ``occurred_at``.

        Returns:
            Serialised envelopes in stream order.
        """
        stream_id = f"{aggregate_type}-{aggregate_id}"
        envelopes: list[EventEnvelope] = await self._store.load(stream_id, from_version)
        if until is not None:
            envelopes = [e for e in envelopes if e.occurred_at < until]
        return [
            {
                "version": e.version,
                "type": e.event.type_name,
                "occurred_at": e.occurred_at.isoformat(),
                "global_position": e.global_position,
            }
            for e in envelopes
        ]


def serialize_events(events: list[DomainEvent], registry: EventRegistry) -> list[dict[str, Any]]:
    """Serialise a list of domain events.

    Args:
        events: Events to serialise.
        registry: Registry providing canonical serialisation.

    Returns:
        Serialised event documents.
    """
    return [registry.serialize(e) for e in events]
