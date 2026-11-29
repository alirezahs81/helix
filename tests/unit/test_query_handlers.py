"""Unit tests for the query bus, history and temporal services."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from helix.application.query_handlers import (
    EventHistoryService,
    QueryBus,
    TemporalQueryService,
)
from helix.domain.commands import Query
from helix.domain.exceptions import AggregateNotFoundError
from tests.conftest import MoneyDeposited, Wallet


def _seed_events(aggregate_id: str = "W-1") -> list[MoneyDeposited]:
    """Build a seeded event list.

    Args:
        aggregate_id: Wallet id.

    Returns:
        The events.
    """
    return [
        MoneyDeposited(aggregate_id=aggregate_id, amount="10", version=1),
        MoneyDeposited(aggregate_id=aggregate_id, amount="5", version=2),
        MoneyDeposited(aggregate_id=aggregate_id, amount="1", version=3),
    ]


@pytest.fixture
def temporal_service(event_store) -> TemporalQueryService:
    """Temporal service wired to the Wallet aggregate.

    Args:
        event_store: Event store fixture.

    Returns:
        The service.
    """
    return TemporalQueryService(event_store, {"Wallet": Wallet})


async def test_query_bus_routing() -> None:
    """Queries route to the registered handler."""

    class Ping(Query):
        """Test query."""

    bus = QueryBus()
    bus.register(Ping, lambda q: _pong())
    assert await bus.ask(Ping()) == "pong"


async def _pong() -> str:
    """Return pong.

    Returns:
        The string pong.
    """
    return "pong"


async def test_query_bus_unknown() -> None:
    """Unknown queries raise KeyError."""

    class Unknown(Query):
        """Unregistered query."""

    with pytest.raises(KeyError):
        await QueryBus().ask(Unknown())


async def test_history(event_store) -> None:
    """History returns envelopes in stream order."""
    await event_store.append("Wallet-W-1", _seed_events(), 0)
    history = await EventHistoryService(event_store).history("Wallet", "W-1")
    assert [h["version"] for h in history] == [1, 2, 3]
    assert history[0]["stream_id"] == "Wallet-W-1"
    assert history[0]["event"]["type"] == "MoneyDeposited"


async def test_temporal_by_version(temporal_service, event_store) -> None:
    """State at a version replays up to that version."""
    await event_store.append("Wallet-W-1", _seed_events(), 0)
    state = await temporal_service.state_at("Wallet", "W-1", version=2)
    assert state["state"]["balance"] == "15"
    assert state["as_of_version"] == 2


async def test_temporal_by_time(temporal_service, event_store) -> None:
    """State at a timestamp includes events up to (and at) that time."""
    base = datetime(2026, 1, 1, tzinfo=UTC)
    seeded = _seed_events()
    seeded[0] = seeded[0].model_copy(update={"occurred_at": base})
    seeded[1] = seeded[1].model_copy(update={"occurred_at": base + timedelta(hours=1)})
    seeded[2] = seeded[2].model_copy(update={"occurred_at": base + timedelta(hours=2)})
    await event_store.append("Wallet-W-1", seeded, 0)
    envelopes = await event_store.load("Wallet-W-1")
    middle = envelopes[1].occurred_at + timedelta(minutes=30)
    state = await temporal_service.state_at("Wallet", "W-1", as_of=middle)
    assert state["state"]["balance"] == "15"
    assert state["as_of_time"] == envelopes[1].occurred_at.isoformat()


async def test_temporal_requires_exactly_one_bound(temporal_service, event_store) -> None:
    """Neither or both bounds are rejected."""
    await event_store.append("Wallet-W-1", _seed_events(), 0)
    from helix.domain.exceptions import HelixError

    with pytest.raises(HelixError, match="exactly one"):
        await temporal_service.state_at("Wallet", "W-1")
    with pytest.raises(HelixError, match="exactly one"):
        await temporal_service.state_at("Wallet", "W-1", version=1, as_of=datetime.now(UTC))


async def test_temporal_before_birth(temporal_service, event_store) -> None:
    """A point in time before the aggregate existed raises."""
    await event_store.append("Wallet-W-1", _seed_events(), 0)
    with pytest.raises(AggregateNotFoundError, match="point in time"):
        past = datetime.now(UTC) - timedelta(days=365)
        await temporal_service.state_at("Wallet", "W-1", as_of=past)


async def test_changes(event_store) -> None:
    """Changes lists event summaries."""
    await event_store.append("Wallet-W-1", _seed_events(), 0)
    service = EventHistoryService(event_store)
    temporal = TemporalQueryService(event_store, {"Wallet": Wallet})
    changes = await temporal.changes("Wallet", "W-1", from_version=2)
    assert [c["version"] for c in changes] == [2, 3]
    assert changes[0]["type"] == "MoneyDeposited"
    _ = service


async def test_serialize_events_helper(registry) -> None:
    """The serialisation helper converts events to documents."""
    from helix.application.query_handlers import serialize_events

    docs = serialize_events(_seed_events(), registry)
    assert docs[0]["type"] == "MoneyDeposited"
    assert docs[0]["amount"] == "10"
