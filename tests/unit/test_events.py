"""Unit tests for event abstractions and the registry."""

from __future__ import annotations

import uuid

import pytest

from helix.domain.events import EventEnvelope, EventRegistry, event_type_name
from helix.domain.exceptions import HelixError
from tests.conftest import MoneyDeposited


def test_event_type_name() -> None:
    """Event type names derive from the class name."""
    assert event_type_name(MoneyDeposited) == "MoneyDeposited"
    event = MoneyDeposited(aggregate_id="W-1", amount="5")
    assert event.type_name == "MoneyDeposited"


def test_event_defaults() -> None:
    """Events get generated ids, version 1 and a timestamp."""
    event = MoneyDeposited(aggregate_id="W-1", amount="5")
    assert isinstance(event.event_id, uuid.UUID)
    assert event.version == 1
    assert event.occurred_at is not None
    assert event.metadata == {}


def test_serialize_roundtrip(registry: EventRegistry) -> None:
    """Events survive a serialise/deserialise roundtrip."""
    event = MoneyDeposited(
        aggregate_id="W-1",
        amount="42",
        version=7,
        metadata={"user": "alice"},
    )
    doc = registry.serialize(event)
    assert doc["type"] == "MoneyDeposited"
    restored = registry.deserialize(doc)
    for field in type(event).model_fields:
        left = getattr(event, field)
        right = getattr(restored, field)
        assert left == right, f"{field}: {left!r} != {right!r}"
    # Payload equality (pydantic object equality also compares fields_set).
    assert restored.model_dump(mode="json") == event.model_dump(mode="json")


def test_deserialize_requires_type(registry: EventRegistry) -> None:
    """Deserialisation fails on documents without a type discriminator."""
    with pytest.raises(ValueError, match="type"):
        registry.deserialize({"amount": "1"})


def test_deserialize_unknown_type(registry: EventRegistry) -> None:
    """Deserialisation fails for unregistered event types."""
    with pytest.raises(KeyError):
        registry.deserialize({"type": "Nope", "amount": "1"})


def test_registry_rejects_collisions() -> None:
    """Registering a different class under the same name is an error."""
    registry = EventRegistry(MoneyDeposited)

    duplicate = type("MoneyDeposited", (MoneyDeposited,), {})
    with pytest.raises(ValueError, match="collision"):
        registry.register(duplicate)


def test_registry_register_same_class_twice_ok() -> None:
    """Registering the identical class twice is idempotent."""
    registry = EventRegistry(MoneyDeposited)
    registry.register(MoneyDeposited)
    assert list(registry.known_types()) == ["MoneyDeposited"]


def test_envelope_properties() -> None:
    """Envelopes expose stream id, global position, version and time."""
    event = MoneyDeposited(aggregate_id="W-1", amount="5", version=3)
    envelope = EventEnvelope(stream_id="Wallet-W-1", global_position=99, event=event)
    assert envelope.version == 3
    assert envelope.occurred_at == event.occurred_at
    assert envelope.stream_id == "Wallet-W-1"


def test_helix_error_problem_details() -> None:
    """Helix errors render RFC 7807 problem details with extras."""
    error = HelixError("boom", resource="wallet-1")
    details = error.to_problem_details()
    assert details["title"] == "Internal error"
    assert details["status"] == 500
    assert details["detail"] == "boom"
    assert details["resource"] == "wallet-1"


def test_helix_error_default_message() -> None:
    """Without a message the title is used as detail."""
    error = HelixError()
    assert error.message == error.title
