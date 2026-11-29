"""Aggregate root base class with event-application and snapshot support.

Aggregates are rehydrated by applying historical events (or the latest
snapshot plus subsequent events). Business logic lives in command methods
that raise new events via :meth:`AggregateRoot.raise_event`; state transitions
happen exclusively in ``_apply_*`` handlers so that rehydration and command
handling follow exactly the same code path.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, TypeVar

from pydantic import BaseModel

from helix.domain.events import DomainEvent, EventRegistry

if TYPE_CHECKING:
    from collections.abc import Callable

TAggregate = TypeVar("TAggregate", bound="AggregateRoot")


class Snapshot(BaseModel):
    """Serialised aggregate state at a specific stream version.

    Attributes:
        aggregate_type: Type name of the aggregate.
        aggregate_id: Identifier of the aggregate.
        version: Stream version the snapshot reflects.
        created_at: When the snapshot was taken.
        state: JSON-serialised aggregate state.
    """

    aggregate_type: str
    aggregate_id: str
    version: int
    created_at: datetime
    state: dict[str, Any]


_CAMEL_1 = re.compile(r"(.)([A-Z][a-z]+)")
_CAMEL_2 = re.compile(r"([a-z0-9])([A-Z])")


def camel_to_snake(name: str) -> str:
    """Convert a CamelCase name to snake_case.

    Args:
        name: The CamelCase name, e.g. ``AccountOpened``.

    Returns:
        The snake_case name, e.g. ``account_opened``.
    """
    partially = _CAMEL_1.sub(r"\1_\2", name)
    return _CAMEL_2.sub(r"\1_\2", partially).lower()


class AggregateRoot:
    """Base class for event-sourced aggregate roots.

    Subclasses implement ``_apply_<event_snake_name>`` methods that mutate
    state, and public command methods that validate invariants and call
    :meth:`raise_event`.
    """

    #: Aggregate type name used in events, streams and snapshots.
    aggregate_type: ClassVar[str] = ""

    def __init__(self, aggregate_id: str) -> None:
        """Create an uninitialised aggregate.

        Args:
            aggregate_id: Identifier of the aggregate instance.
        """
        if not self.aggregate_type:
            msg = f"{type(self).__name__} must define the 'aggregate_type' class attribute"
            raise ValueError(msg)
        self.id = aggregate_id
        self.version: int = 0
        self._pending_events: list[DomainEvent] = []
        self._registry: EventRegistry = EventRegistry()

    # ------------------------------------------------------------------
    # Event application
    # ------------------------------------------------------------------

    def raise_event(self, event: DomainEvent) -> None:
        """Raise a new event from command handling.

        The event is applied immediately (updating state) and buffered so the
        repository can persist it in the same transaction.

        Args:
            event: The fully-populated event to raise. ``version`` will be
                stamped with the next stream version.

        Raises:
            ValueError: If the event belongs to another aggregate.
        """
        if event.aggregate_id != self.id:
            msg = f"Event for aggregate {event.aggregate_id!r} raised on aggregate {self.id!r}"
            raise ValueError(msg)
        next_version = self.version + 1
        stamped = event.model_copy(update={"version": next_version})
        self._apply(stamped)
        self._pending_events.append(stamped)

    def _apply(self, event: DomainEvent) -> None:
        """Apply an event to aggregate state via its ``_apply_`` handler.

        Args:
            event: The event to apply.

        Raises:
            ValueError: If no handler exists for the event type.
        """
        handler = self._handler_for(event)
        if handler is None:
            msg = f"{type(self).__name__} does not handle event {event.type_name}"
            raise ValueError(msg)
        handler(event)
        self.version = event.version

    def _handler_for(self, event: DomainEvent) -> Callable[[DomainEvent], None] | None:
        """Resolve the ``_apply_`` handler for an event.

        Args:
            event: The event needing a handler.

        Returns:
            The bound handler, or ``None`` when the aggregate does not handle
            the event type.
        """
        name = f"_apply_{camel_to_snake(event.type_name)}"
        method = getattr(self, name, None)
        if method is not None and callable(method):
            return method  # type: ignore[no-any-return]
        return None

    def register_event_types(self, registry: EventRegistry) -> None:
        """Register this aggregate's known event types for (de)serialisation.

        Args:
            registry: The registry to seed with this aggregate's events.
        """
        self._registry = registry

    # ------------------------------------------------------------------
    # Rehydration
    # ------------------------------------------------------------------

    @classmethod
    def from_events(
        cls: type[TAggregate], events: list[DomainEvent], aggregate_id: str
    ) -> TAggregate:
        """Rehydrate an aggregate by replaying events.

        Args:
            events: Historical events in stream order.
            aggregate_id: Identifier of the aggregate.

        Returns:
            The rehydrated aggregate.

        Raises:
            ValueError: If no events are supplied (an aggregate must be born
                from at least one event).
        """
        if not events:
            msg = f"Cannot rehydrate aggregate {aggregate_id!r} from an empty event list"
            raise ValueError(msg)
        aggregate = cls(aggregate_id)
        for event in events:
            aggregate._apply(event)
        aggregate._pending_events = []
        return aggregate

    # ------------------------------------------------------------------
    # Snapshots
    # ------------------------------------------------------------------

    def take_snapshot(self) -> Snapshot:
        """Serialise current state into a snapshot.

        Returns:
            A :class:`Snapshot` capturing the aggregate's current state.

        Raises:
            TypeError: If the aggregate subclass does not implement
                ``_snapshot_state``/``_restore_state``.
        """
        return Snapshot(
            aggregate_type=self.aggregate_type,
            aggregate_id=self.id,
            version=self.version,
            created_at=_utcnow(),
            state=self._snapshot_state(),
        )

    def _snapshot_state(self) -> dict[str, Any]:
        """Return the JSON-serialisable state of this aggregate.

        Returns:
            A dict of all state that must survive snapshotting.

        Raises:
            NotImplementedError: When the subclass does not support snapshots.
        """
        raise NotImplementedError(
            f"{type(self).__name__} must implement _snapshot_state() to support snapshots"
        )

    def temporal_state(self) -> dict[str, Any]:
        """Return the aggregate's current state for temporal query results.

        Defaults to :meth:`_snapshot_state` so aggregates that support
        snapshots get temporal queries for free.

        Returns:
            JSON-serialisable aggregate state.
        """
        return self._snapshot_state()

    def _restore_state(self, state: dict[str, Any]) -> None:
        """Restore state from a snapshot payload.

        Args:
            state: The previously serialised state.

        Raises:
            NotImplementedError: When the subclass does not support snapshots.
        """
        raise NotImplementedError(
            f"{type(self).__name__} must implement _restore_state() to support snapshots"
        )

    @classmethod
    def from_snapshot(cls: type[TAggregate], snapshot: Snapshot) -> TAggregate:
        """Rebuild an aggregate from a snapshot.

        Args:
            snapshot: The snapshot to restore from.

        Returns:
            The restored aggregate ready to receive subsequent events.
        """
        aggregate = cls(snapshot.aggregate_id)
        aggregate._restore_state(snapshot.state)
        aggregate.version = snapshot.version
        aggregate._pending_events = []
        return aggregate


def _utcnow() -> datetime:
    """Current UTC time."""
    return datetime.now(UTC)
