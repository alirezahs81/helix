"""Unit of Work and aggregate repository.

The repository hides snapshotting, event rehydration and optimistic
concurrency behind a simple load/save pair, and is generic over the aggregate
type. A :class:`UnitOfWork` bundles an event store, snapshot store and
repository so command handlers operate against one consistent transactional
boundary.
"""

from __future__ import annotations

from typing import Any, Generic, TypeVar

from helix.domain.aggregates import AggregateRoot, Snapshot
from helix.domain.events import DomainEvent, EventRegistry
from helix.domain.exceptions import AggregateNotFoundError
from helix.infrastructure.event_store import EventStore
from helix.infrastructure.snapshot_store import SnapshotStore

TAggregate = TypeVar("TAggregate", bound=AggregateRoot)

#: Default number of pending events after which a snapshot is written.
DEFAULT_SNAPSHOT_INTERVAL = 100


class AggregateRepository(Generic[TAggregate]):
    """Repository for a single aggregate type.

    Loads combine the newest snapshot with subsequent events; saves append
    pending events with an optimistic concurrency check and optionally write
    a new snapshot.
    """

    def __init__(
        self,
        event_store: EventStore,
        snapshot_store: SnapshotStore,
        registry: EventRegistry,
        *,
        snapshot_interval: int = DEFAULT_SNAPSHOT_INTERVAL,
    ) -> None:
        """Create a repository.

        Args:
            event_store: The append-only event store.
            snapshot_store: Store for aggregate snapshots.
            registry: Event registry used for (de)serialisation.
            snapshot_interval: Write a snapshot whenever more than this many
                events have accumulated for an aggregate.
        """
        self._event_store = event_store
        self._snapshot_store = snapshot_store
        self._registry = registry
        self._snapshot_interval = max(1, snapshot_interval)

    def stream_id(self, aggregate_id: str) -> str:
        """Return the event stream id for an aggregate id.

        Args:
            aggregate_id: Identifier of the aggregate.

        Returns:
            Stream id in ``<type>-<id>`` form.
        """
        return f"{self.aggregate_type}-{aggregate_id}"

    @property
    def aggregate_type(self) -> str:
        """Aggregate type handled by this repository (derived from streams)."""
        raise NotImplementedError

    async def load(self, aggregate_cls: type[TAggregate], aggregate_id: str) -> TAggregate:
        """Load an aggregate using snapshot + subsequent events.

        Args:
            aggregate_cls: The concrete aggregate class to instantiate.
            aggregate_id: Identifier of the aggregate.

        Returns:
            The rehydrated aggregate.

        Raises:
            AggregateNotFoundError: If no snapshot and no events exist.
        """
        stream_id = self.stream_id(aggregate_id)
        snapshot = await self._snapshot_store.load(self.aggregate_type, aggregate_id)
        start_version = 1
        aggregate: TAggregate | None = None
        if snapshot is not None:
            aggregate = aggregate_cls.from_snapshot(snapshot)
            start_version = snapshot.version + 1
        envelopes = await self._event_store.load(stream_id, start_version=start_version)
        if snapshot is None and not envelopes:
            raise AggregateNotFoundError(self.aggregate_type, aggregate_id)
        if aggregate is None:
            aggregate = aggregate_cls.from_events([e.event for e in envelopes], aggregate_id)
        else:
            for envelope in envelopes:
                aggregate._apply(envelope.event)
        aggregate._pending_events = []
        aggregate.register_event_types(self._registry)
        return aggregate

    async def save(self, aggregate: TAggregate) -> int:
        """Persist an aggregate's pending events (and maybe a snapshot).

        Args:
            aggregate: The aggregate whose ``_pending_events`` are flushed.

        Returns:
            The new current version of the stream.

        Raises:
            ConcurrencyError: If the stream changed concurrently.
        """
        stream_id = self.stream_id(aggregate.id)
        expected = aggregate.version - len(aggregate._pending_events)
        new_version = await self._event_store.append(stream_id, aggregate._pending_events, expected)
        if new_version % self._snapshot_interval == 0:
            await self._maybe_snapshot(aggregate)
        aggregate._pending_events = []
        return new_version

    async def _maybe_snapshot(self, aggregate: TAggregate) -> None:
        """Write a snapshot if the aggregate supports it.

        Args:
            aggregate: The aggregate to snapshot.
        """
        try:
            snapshot = aggregate.take_snapshot()
        except NotImplementedError:
            return
        await self._snapshot_store.save(snapshot)


class UnitOfWork:
    """Transactional boundary bundling store and repository access.

    A minimal unit of work for command handlers: it owns the event store,
    snapshot store and per-type repositories created lazily.
    """

    def __init__(
        self,
        event_store: EventStore,
        snapshot_store: SnapshotStore,
        registry: EventRegistry,
        *,
        snapshot_interval: int = DEFAULT_SNAPSHOT_INTERVAL,
    ) -> None:
        """Create the unit of work.

        Args:
            event_store: The append-only event store.
            snapshot_store: Store for aggregate snapshots.
            registry: Event registry used for (de)serialisation.
            snapshot_interval: Snapshot cadence for repositories.
        """
        self.event_store = event_store
        self.snapshot_store = snapshot_store
        self.registry = registry
        self._snapshot_interval = snapshot_interval
        self._repositories: dict[str, AggregateRepository[Any]] = {}

    def repository_for(
        self,
        aggregate_type: str,
        aggregate_cls: type[TAggregate],
    ) -> AggregateRepository[TAggregate]:
        """Get (or create) the repository for an aggregate type.

        Args:
            aggregate_type: Aggregate type name.
            aggregate_cls: The concrete aggregate class.

        Returns:
            The repository bound to that aggregate type.
        """
        repo = self._repositories.get(aggregate_type)
        if repo is None:
            repo = _TypedRepository(
                self.event_store,
                self.snapshot_store,
                self.registry,
                aggregate_type=aggregate_type,
                snapshot_interval=self._snapshot_interval,
            )
            self._repositories[aggregate_type] = repo
        return repo

    def events(self, events: list[type[DomainEvent]]) -> None:
        """Register event types with the unit of work's registry.

        Args:
            events: Event classes to register.
        """
        for event_cls in events:
            self.registry.register(event_cls)


class _TypedRepository(AggregateRepository[TAggregate]):
    """Repository bound to a concrete aggregate type name."""

    def __init__(
        self,
        event_store: EventStore,
        snapshot_store: SnapshotStore,
        registry: EventRegistry,
        *,
        aggregate_type: str,
        snapshot_interval: int,
    ) -> None:
        """Create a typed repository.

        Args:
            event_store: The append-only event store.
            snapshot_store: Store for aggregate snapshots.
            registry: Event registry.
            aggregate_type: Aggregate type name.
            snapshot_interval: Snapshot cadence.
        """
        super().__init__(
            event_store,
            snapshot_store,
            registry,
            snapshot_interval=snapshot_interval,
        )
        self._type = aggregate_type

    @property
    def aggregate_type(self) -> str:
        """Aggregate type handled by this repository."""
        return self._type

    def __repr__(self) -> str:
        """Developer-friendly representation."""
        return f"_TypedRepository(type={self._type!r})"


__all__ = [
    "DEFAULT_SNAPSHOT_INTERVAL",
    "AggregateRepository",
    "Snapshot",
    "UnitOfWork",
]
