"""Unit tests for the unit of work and aggregate repository."""

from __future__ import annotations

import pytest

from helix.domain.exceptions import AggregateNotFoundError
from helix.infrastructure.event_store import InMemoryEventStore
from helix.infrastructure.snapshot_store import InMemorySnapshotStore
from helix.infrastructure.unit_of_work import UnitOfWork
from tests.conftest import MoneyDeposited, Wallet


@pytest.fixture
def uow(event_store: InMemoryEventStore, registry) -> UnitOfWork:
    """Unit of work for Wallet aggregates.

    Args:
        event_store: Event store fixture.
        registry: Event registry fixture.

    Returns:
        The unit of work.
    """
    return UnitOfWork(event_store, InMemorySnapshotStore(), registry, snapshot_interval=2)


async def test_repository_load_missing(uow: UnitOfWork) -> None:
    """Loading a non-existent aggregate raises."""
    from decimal import Decimal

    repo = uow.repository_for("Wallet", Wallet)
    with pytest.raises(AggregateNotFoundError):
        await repo.load(Wallet, "W-404")
    _ = Decimal


async def test_repository_save_and_load(uow: UnitOfWork) -> None:
    """Saved aggregates reload with identical state."""
    from decimal import Decimal

    repo = uow.repository_for("Wallet", Wallet)
    wallet = Wallet("W-1")
    wallet.deposit(Decimal("10"))
    wallet.deposit(Decimal("5"))
    new_version = await repo.save(wallet)
    assert new_version == 2
    loaded = await repo.load(Wallet, "W-1")
    assert loaded.balance == Decimal("15")
    assert loaded.version == 2
    assert loaded._pending_events == []


async def test_repository_optimistic_conflict(
    uow: UnitOfWork, event_store: InMemoryEventStore
) -> None:
    """Concurrent saves conflict on version."""
    from decimal import Decimal

    from helix.domain.exceptions import ConcurrencyError

    repo = uow.repository_for("Wallet", Wallet)
    first = Wallet("W-1")
    first.deposit(Decimal("1"))
    await repo.save(first)

    stale = await repo.load(Wallet, "W-1")
    fresh = await repo.load(Wallet, "W-1")
    fresh.deposit(Decimal("1"))
    await repo.save(fresh)
    stale.deposit(Decimal("1"))
    with pytest.raises(ConcurrencyError):
        await repo.save(stale)


async def test_snapshot_written_on_interval(
    uow: UnitOfWork, event_store: InMemoryEventStore
) -> None:
    """Snapshots are written at the configured interval."""
    from decimal import Decimal

    repo = uow.repository_for("Wallet", Wallet)
    wallet = Wallet("W-1")
    wallet.deposit(Decimal("1"))
    wallet.deposit(Decimal("1"))  # version 2 == interval -> snapshot
    await repo.save(wallet)
    snapshot = await uow.snapshot_store.load("Wallet", "W-1")
    assert snapshot is not None
    assert snapshot.version == 2

    # Rehydration uses the snapshot + later events.
    more = Wallet.from_snapshot(snapshot)
    more.deposit(Decimal("1"))
    await repo.save(more)
    loaded = await repo.load(Wallet, "W-1")
    assert loaded.balance == Decimal("3")


async def test_repository_stream_id(uow: UnitOfWork) -> None:
    """Stream ids follow the type-id convention."""
    repo = uow.repository_for("Wallet", Wallet)
    assert repo.stream_id("W-9") == "Wallet-W-9"
    assert repo.aggregate_type == "Wallet"


async def test_repository_reuses_instances(uow: UnitOfWork) -> None:
    """Repositories are cached per aggregate type."""
    first = uow.repository_for("Wallet", Wallet)
    second = uow.repository_for("Wallet", Wallet)
    assert first is second


async def test_uow_registers_events(uow: UnitOfWork) -> None:
    """The unit of work exposes its registry for event registration."""
    uow.events([MoneyDeposited])
    assert uow.registry.get("MoneyDeposited") is MoneyDeposited
