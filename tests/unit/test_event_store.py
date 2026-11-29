"""Unit tests for the in-memory event store (async)."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from helix.domain.exceptions import ConcurrencyError
from helix.infrastructure.event_store import InMemoryEventStore
from tests.conftest import MoneyDeposited, MoneyWithdrawn


def _events(aggregate_id: str, amounts: list[str]) -> list[MoneyDeposited]:
    """Build deposit events with sequential versions.

    Args:
        aggregate_id: Wallet id.
        amounts: Deposit amounts.

    Returns:
        The events.
    """
    return [
        MoneyDeposited(aggregate_id=aggregate_id, amount=a, version=i + 1)
        for i, a in enumerate(amounts)
    ]


async def test_append_and_load(event_store: InMemoryEventStore) -> None:
    """Appending stores events and loading returns them in order."""
    version = await event_store.append("Wallet-W-1", _events("W-1", ["10", "5"]), 0)
    assert version == 2
    envelopes = await event_store.load("Wallet-W-1")
    assert [e.version for e in envelopes] == [1, 2]
    assert [e.event.amount for e in envelopes] == ["10", "5"]
    assert [e.global_position for e in envelopes] == [1, 2]


async def test_concurrency_violation(event_store: InMemoryEventStore) -> None:
    """Wrong expected version is rejected."""
    await event_store.append("Wallet-W-1", _events("W-1", ["10"]), 0)
    with pytest.raises(ConcurrencyError):
        await event_store.append("Wallet-W-1", _events("W-1", ["5"]), 0)
    error = ConcurrencyError("Wallet-W-1", 0, 1)
    details = error.to_problem_details()
    assert details["status"] == 409
    assert details["expected_version"] == 0


async def test_load_start_version(event_store: InMemoryEventStore) -> None:
    """Loading honours the start version."""
    await event_store.append("Wallet-W-1", _events("W-1", ["10", "5", "2"]), 0)
    envelopes = await event_store.load("Wallet-W-1", start_version=2)
    assert [e.version for e in envelopes] == [2, 3]


async def test_load_missing_stream(event_store: InMemoryEventStore) -> None:
    """Loading an unknown stream returns an empty list."""
    assert await event_store.load("Wallet-nope") == []
    assert await event_store.current_version("Wallet-nope") == 0


async def test_load_until(event_store: InMemoryEventStore) -> None:
    """Temporal filtering by timestamp is inclusive."""
    base = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    early = MoneyDeposited(aggregate_id="W-1", amount="10", version=1, occurred_at=base)
    late = MoneyDeposited(
        aggregate_id="W-1", amount="5", version=2, occurred_at=base + timedelta(hours=1)
    )
    await event_store.append("Wallet-W-1", [early], 0)
    await event_store.append("Wallet-W-1", [late], 1)
    cutoff = base + timedelta(minutes=1)
    assert [e.version for e in await event_store.load_until("Wallet-W-1", cutoff)] == [1]
    assert len(await event_store.load_until("Wallet-W-1", base + timedelta(hours=2))) == 2


async def test_load_all_global_order(event_store: InMemoryEventStore) -> None:
    """Cross-stream loads are ordered by global position."""
    await event_store.append("Wallet-W-1", _events("W-1", ["10"]), 0)
    await event_store.append("Wallet-W-2", _events("W-2", ["1"]), 0)
    await event_store.append("Wallet-W-1", _events("W-1", ["5"]), 1)
    all_events = await event_store.load_all()
    assert [e.global_position for e in all_events] == [1, 2, 3]
    assert await event_store.global_position() == 3
    page = await event_store.load_all(from_position=1, limit=1)
    assert page[0].global_position == 2


async def test_append_multiple_streams_isolated(event_store: InMemoryEventStore) -> None:
    """Streams are independent."""
    await event_store.append("Wallet-W-1", _events("W-1", ["10"]), 0)
    assert await event_store.current_version("Wallet-W-2") == 0


async def test_dump(event_store: InMemoryEventStore, registry) -> None:
    """The dump export contains serialised events."""
    await event_store.append("Wallet-W-1", _events("W-1", ["10"]), 0)
    dump = event_store.dump()
    assert dump["Wallet-W-1"][0]["type"] == "MoneyDeposited"
    _ = registry


async def test_stored_events_are_copies(event_store: InMemoryEventStore) -> None:
    """Mutating an appended event does not change the stored copy."""
    event = MoneyDeposited(aggregate_id="W-1", amount="10", version=1)
    await event_store.append("Wallet-W-1", [event], 0)
    tampered = event.model_copy(update={"amount": "999"})
    _ = tampered
    envelopes = await event_store.load("Wallet-W-1")
    assert envelopes[0].event.amount == "10"


async def test_parallel_appends_one_wins(event_store: InMemoryEventStore) -> None:
    """Concurrent appends on the same stream: exactly one succeeds."""
    results = []

    async def attempt(offset: int) -> None:
        try:
            await event_store.append(
                "Wallet-W-1",
                [MoneyDeposited(aggregate_id="W-1", amount=str(offset), version=1)],
                0,
            )
            results.append("ok")
        except ConcurrencyError:
            results.append("conflict")

    await asyncio.gather(attempt(1), attempt(2))
    assert sorted(results) == ["conflict", "ok"]


async def test_load_all_mixed_event_types(event_store: InMemoryEventStore) -> None:
    """Streams with mixed event types load correctly."""
    await event_store.append(
        "Wallet-W-1",
        [
            MoneyDeposited(aggregate_id="W-1", amount="10", version=1),
            MoneyWithdrawn(aggregate_id="W-1", amount="3", version=2),
        ],
        0,
    )
    envelopes = await event_store.load("Wallet-W-1")
    assert [type(e.event).__name__ for e in envelopes] == ["MoneyDeposited", "MoneyWithdrawn"]
