"""Base event abstractions: versioned domain events and event envelopes.

Domain events are Pydantic models so that they serialise deterministically to
and from JSON. Every event carries its aggregate identity and the stream
version at which it was recorded; ``EventEnvelope`` adds global ordering
information assigned by the event store.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from typing import Any

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_serializer,
    model_validator,
)

UTCNOW: Callable[[], datetime] = lambda: datetime.now(UTC)  # noqa: E731


def new_event_id() -> uuid.UUID:
    """Generate a fresh event identifier."""
    return uuid.uuid4()


def event_type_name(event: type[BaseModel] | BaseModel) -> str:
    """Return the canonical (CamelCase) event type name used for serialisation.

    Args:
        event: An event class or instance.

    Returns:
        The event type name, e.g. ``AccountOpened``.
    """
    cls = event if isinstance(event, type) else type(event)
    return cls.__name__


class DomainEvent(BaseModel):
    """Base class for all domain events.

    Subclasses declare payload fields. Framework-level fields (identity,
    version, timestamps, correlation metadata) are provided automatically and
    validated on load: a payload-only event can be rehydrated from storage by
    calling ``DomainEvent.model_validate`` with the full stored document.
    """

    model_config = ConfigDict(frozen=True)

    event_id: uuid.UUID = Field(default_factory=new_event_id)
    aggregate_id: str
    aggregate_type: str
    version: int = Field(default=1, ge=1)
    occurred_at: datetime = Field(default_factory=UTCNOW)
    correlation_id: uuid.UUID | None = None
    causation_id: uuid.UUID | None = None
    metadata: dict[str, str] = Field(default_factory=dict)

    @field_validator("occurred_at", mode="after")
    @classmethod
    def _normalise_timezone(cls, value: datetime) -> datetime:
        """Normalise timestamps to timezone-aware UTC.

        Args:
            value: The parsed timestamp.

        Returns:
            The timestamp expressed in UTC.
        """
        return value.astimezone(UTC)

    @property
    def type_name(self) -> str:
        """Canonical event type name (``AccountOpened``)."""
        return event_type_name(self)

    @model_serializer(mode="wrap")
    def _serialize(self, handler: Any) -> dict[str, Any]:
        data: dict[str, Any] = dict(handler(self))
        data["type"] = self.type_name
        return data

    @model_validator(mode="before")
    @classmethod
    def _restore_type(cls, data: Any) -> Any:
        # When loading from storage the discriminator field ``type`` must not be
        # fed to the payload model itself.
        if isinstance(data, dict) and "type" in data and data["type"] == cls.__name__:
            data = {k: v for k, v in data.items() if k != "type"}
        return data


class EventEnvelope(BaseModel):
    """A domain event plus the storage metadata assigned by the event store.

    Attributes:
        stream_id: Identifier of the aggregate stream the event belongs to.
        global_position: Monotonically increasing position across all streams.
        event: The deserialised domain event.
    """

    model_config = ConfigDict(frozen=True)

    stream_id: str
    global_position: int
    event: DomainEvent

    @property
    def version(self) -> int:
        """Stream version of the wrapped event."""
        return self.event.version

    @property
    def occurred_at(self) -> datetime:
        """Time at which the wrapped event was recorded."""
        return self.event.occurred_at


class EventRegistry:
    """Registry mapping event type names to event classes.

    Used by stores and projections to deserialise persisted events. Register
    every event class of the bounded context during application wiring.
    """

    def __init__(self, *events: type[DomainEvent]) -> None:
        """Create a registry seeded with the given event classes.

        Args:
            events: Event classes to register immediately.
        """
        self._by_name: dict[str, type[DomainEvent]] = {}
        for event in events:
            self.register(event)

    def register(self, event_cls: type[DomainEvent]) -> None:
        """Register an event class.

        Args:
            event_cls: The event class to register.

        Raises:
            ValueError: If a different class with the same name is registered.
        """
        name = event_type_name(event_cls)
        existing = self._by_name.get(name)
        if existing is not None and existing is not event_cls:
            msg = f"Event type name collision: {name!r} already registered"
            raise ValueError(msg)
        self._by_name[name] = event_cls

    def get(self, name: str) -> type[DomainEvent]:
        """Resolve an event class by type name.

        Args:
            name: The canonical event type name.

        Returns:
            The registered event class.

        Raises:
            KeyError: If the name is unknown.
        """
        try:
            return self._by_name[name]
        except KeyError:
            msg = f"Unknown event type {name!r}"
            raise KeyError(msg) from None

    def known_types(self) -> Iterator[str]:
        """Iterate over all registered event type names."""
        return iter(self._by_name)

    def serialize(self, event: DomainEvent) -> dict[str, Any]:
        """Serialise an event to a JSON-compatible dict.

        Args:
            event: The event to serialise.

        Returns:
            A dict containing the type discriminator and all fields.
        """
        doc: dict[str, Any] = event.model_dump(mode="json")
        doc["type"] = event.type_name
        return doc

    def deserialize(self, doc: dict[str, Any]) -> DomainEvent:
        """Deserialise an event from its stored dict form.

        Args:
            doc: The stored event document, including its ``type`` field.

        Returns:
            The reconstructed domain event instance.

        Raises:
            KeyError: If the event type was never registered.
        """
        name = doc.get("type")
        if not isinstance(name, str):
            msg = f"Stored event document is missing a valid 'type' field: {doc!r}"
            raise ValueError(msg)
        cls = self.get(name)
        return cls.model_validate(doc)
