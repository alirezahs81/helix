"""Event store: append-only, stream-per-aggregate storage with optimistic concurrency.

Two implementations are provided:

* :class:`InMemoryEventStore` - used by tests and local development.
* :class:`PostgresEventStore` (in ``helix.infrastructure.postgres``) - the
  production implementation backed by SQLAlchemy 2.0 + asyncpg.

Both implementations share the :class:`EventStore` protocol so application
code is storage-agnostic (hexagonal architecture).
"""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any, Protocol, runtime_checkable

from helix.domain.events import DomainEvent, EventEnvelope, EventRegistry
from helix.domain.exceptions import ConcurrencyError


@runtime_checkable
class EventStore(Protocol):
    """Storage contract for append-only event streams."""

    async def append(
        self,
        stream_id: str,
        events: list[DomainEvent],
        expected_version: int,
    ) -> int:
        """Append events to a stream with an optimistic concurrency check.

        Args:
            stream_id: Aggregate stream identifier.
            events: Events to append, in order.
            expected_version: Version the caller believes the stream is at
                (``0`` for a brand new stream).

        Returns:
            The new current version of the stream.

        Raises:
            ConcurrencyError: If the stream's actual version differs.
        """
        ...

    async def load(self, stream_id: str, start_version: int = 1) -> list[EventEnvelope]:
        """Load events of a stream from ``start_version`` onwards.

        Args:
            stream_id: Aggregate stream identifier.
            start_version: First version to include (inclusive, 1-based).

        Returns:
            Events in stream order; empty if the stream does not exist.
        """
        ...

    async def load_until(self, stream_id: str, until: datetime) -> list[EventEnvelope]:
        """Load events of a stream recorded at or before ``until``.

        Args:
            stream_id: Aggregate stream identifier.
            until: Inclusive upper bound on ``occurred_at``.

        Returns:
            Events in stream order.
        """
        ...

    async def load_all(self, from_position: int = 0, limit: int = 1000) -> list[EventEnvelope]:
        """Load events across all streams in global order.

        Args:
            from_position: Exclusive lower bound on the global position.
            limit: Maximum number of events to return.

        Returns:
            Events ordered by global position.
        """
        ...

    async def current_version(self, stream_id: str) -> int:
        """Return the current version of a stream (``0`` if unknown)."""
        ...

    async def global_position(self) -> int:
        """Return the current global position of the store."""
        ...


class InMemoryEventStore:
    """Thread/async-safe in-memory :class:`EventStore` for tests and dev.

    Streams are keyed by stream id; a single lock guards appends so optimistic
    concurrency semantics match the production Postgres implementation.
    """

    def __init__(self, registry: EventRegistry) -> None:
        """Create an empty store.

        Args:
            registry: Registry used to clone events on append (so callers
                cannot mutate stored events after the fact).
        """
        self._registry = registry
        self._streams: dict[str, list[EventEnvelope]] = {}
        self._global_position: int = 0
        self._lock = asyncio.Lock()

    async def append(
        self,
        stream_id: str,
        events: list[DomainEvent],
        expected_version: int,
    ) -> int:
        """Append events with an optimistic concurrency check.

        Args:
            stream_id: Aggregate stream identifier.
            events: Events to append.
            expected_version: Version the caller expects the stream to be at.

        Returns:
            The new current version of the stream.

        Raises:
            ConcurrencyError: On version mismatch.
        """
        async with self._lock:
            existing = self._streams.get(stream_id, [])
            actual_version = existing[-1].version if existing else 0
            if actual_version != expected_version:
                raise ConcurrencyError(stream_id, expected_version, actual_version)
            envelopes: list[EventEnvelope] = []
            for event in events:
                self._global_position += 1
                persisted = event.model_copy(deep=True)
                envelopes.append(
                    EventEnvelope(
                        stream_id=stream_id,
                        global_position=self._global_position,
                        event=persisted,
                    )
                )
            self._streams[stream_id] = existing + envelopes
            return actual_version + len(events)

    async def load(self, stream_id: str, start_version: int = 1) -> list[EventEnvelope]:
        """Load events from ``start_version`` onwards.

        Args:
            stream_id: Aggregate stream identifier.
            start_version: First version to include.

        Returns:
            Events in stream order.
        """
        return [e for e in self._streams.get(stream_id, []) if e.version >= start_version]

    async def load_until(self, stream_id: str, until: datetime) -> list[EventEnvelope]:
        """Load events recorded at or before ``until``.

        Args:
            stream_id: Aggregate stream identifier.
            until: Inclusive upper bound on ``occurred_at``.

        Returns:
            Events in stream order.
        """
        return [e for e in self._streams.get(stream_id, []) if e.occurred_at <= until]

    async def load_all(self, from_position: int = 0, limit: int = 1000) -> list[EventEnvelope]:
        """Load all events across streams in global order.

        Args:
            from_position: Exclusive lower bound on the global position.
            limit: Maximum number of events to return.

        Returns:
            Events ordered by global position.
        """
        all_events = sorted(
            (e for stream in self._streams.values() for e in stream),
            key=lambda e: e.global_position,
        )
        return [e for e in all_events if e.global_position > from_position][:limit]

    async def current_version(self, stream_id: str) -> int:
        """Return the stream's current version, ``0`` when unknown.

        Args:
            stream_id: Aggregate stream identifier.

        Returns:
            Current version or ``0``.
        """
        stream = self._streams.get(stream_id)
        return stream[-1].version if stream else 0

    async def global_position(self) -> int:
        """Return the current global position.

        Returns:
            Highest assigned global position.
        """
        return self._global_position

    def dump(self) -> dict[str, list[dict[str, Any]]]:
        """Export all streams as JSON documents (dev/debug helper).

        Returns:
            Mapping of stream id to serialised event documents.

        Raises:
            ValidationError: If a stored event fails serialisation (never for
                well-formed events).
        """
        out: dict[str, list[dict[str, Any]]] = {}
        for stream_id, envelopes in self._streams.items():
            out[stream_id] = [self._registry.serialize(e.event) for e in envelopes]
        return out
