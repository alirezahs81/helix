"""Unit tests for aggregate roots, snapshots and temporal state."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from helix.domain.aggregates import AggregateRoot, Snapshot, camel_to_snake
from helix.domain.events import DomainEvent
from helix.domain.exceptions import DomainError
from helix.infrastructure.snapshot_store import InMemorySnapshotStore
from tests.conftest import MoneyDeposited, MoneyWithdrawn, Wallet


def test_camel_to_snake() -> None:
    """CamelCase converts to snake_case."""
    assert camel_to_snake("AccountOpened") == "account_opened"
    assert camel_to_snake("MoneyDeposited") == "money_deposited"
    assert camel_to_snake("HTTPResponse") == "http_response"


def test_aggregate_requires_type() -> None:
    """Aggregates without aggregate_type are rejected."""

    class Bad(AggregateRoot):
        """Aggregate without a type."""

        def __init__(self, aggregate_id: str) -> None:
            """Init."""
            super().__init__(aggregate_id)

    with pytest.raises(ValueError, match="aggregate_type"):
        Bad("W-1")


def test_raise_event_stamps_versions() -> None:
    """Raised events get sequential versions and apply immediately."""
    wallet = Wallet("W-1")
    wallet.deposit(Decimal("10"))
    wallet.deposit(Decimal("5"))
    assert wallet.version == 2
    assert wallet.balance == Decimal("15")
    assert len(wallet._pending_events) == 2


def test_raise_event_wrong_aggregate() -> None:
    """Events for another aggregate are rejected."""
    wallet = Wallet("W-1")
    with pytest.raises(ValueError, match="raised on aggregate"):
        wallet.raise_event(MoneyDeposited(aggregate_id="W-2", amount="1"))


def test_unknown_event_handler() -> None:
    """Applying an event with no _apply_ handler fails."""

    class WalletUnknown(DomainEvent):
        """Event Wallet does not handle."""

        aggregate_type: str = "Wallet"
        payload: str = ""

    wallet = Wallet("W-1")
    with pytest.raises(ValueError, match="does not handle"):
        wallet._apply(WalletUnknown(aggregate_id="W-1", version=1))


def test_from_events_rehydrates() -> None:
    """Rehydration replays all events and clears pending."""
    events = [
        MoneyDeposited(aggregate_id="W-1", amount="10", version=1),
        MoneyWithdrawn(aggregate_id="W-1", amount="4", version=2),
    ]
    wallet = Wallet.from_events(events, "W-1")
    assert wallet.balance == Decimal("6")
    assert wallet.version == 2
    assert wallet._pending_events == []


def test_from_events_empty_rejected() -> None:
    """Rehydration from zero events is rejected."""
    with pytest.raises(ValueError, match="empty event list"):
        Wallet.from_events([], "W-1")


def test_snapshot_roundtrip() -> None:
    """Snapshots restore state and version."""
    wallet = Wallet("W-1")
    wallet.deposit(Decimal("25"))
    snapshot = wallet.take_snapshot()
    assert isinstance(snapshot, Snapshot)
    assert snapshot.version == 1
    restored = Wallet.from_snapshot(snapshot)
    assert restored.balance == Decimal("25")
    assert restored.version == 1


def test_snapshot_unsupported() -> None:
    """Aggregates without snapshot support raise NotImplementedError."""

    class NoSnapshot(Wallet):
        """Wallet without snapshot support."""

        def _snapshot_state(self) -> dict[str, str]:
            """Unsupported."""
            raise NotImplementedError

    wallet = NoSnapshot("W-1")
    wallet.deposit(Decimal("1"))
    with pytest.raises(NotImplementedError):
        wallet.take_snapshot()


def test_temporal_state_defaults_to_snapshot_state() -> None:
    """temporal_state falls back to _snapshot_state."""
    wallet = Wallet("W-1")
    wallet.deposit(Decimal("9"))
    assert wallet.temporal_state() == {"balance": "9"}


def test_snapshot_store_rejects_older() -> None:
    """InMemorySnapshotStore refuses to overwrite newer with older."""

    from helix.domain.exceptions import SnapshotStoreError

    store = InMemorySnapshotStore()
    snap = Snapshot(
        aggregate_type="Wallet",
        aggregate_id="W-1",
        version=5,
        created_at=datetime.now(UTC),
        state={"balance": "10"},
    )
    asyncio.run(store.save(snap))
    older = snap.model_copy(update={"version": 3})
    with pytest.raises(SnapshotStoreError, match="older"):
        asyncio.run(store.save(older))


def test_snapshot_store_requires_identity() -> None:
    """Snapshots without identity are rejected."""

    from helix.domain.exceptions import SnapshotStoreError

    store = InMemorySnapshotStore()
    bad = Snapshot(
        aggregate_type="",
        aggregate_id="",
        version=1,
        created_at=datetime.now(UTC),
        state={},
    )
    with pytest.raises(SnapshotStoreError):
        asyncio.run(store.save(bad))


def test_wallet_domain_rules() -> None:
    """Business rules: positive amounts and sufficient funds."""
    wallet = Wallet("W-1")
    with pytest.raises(ValueError, match="positive"):
        wallet.deposit(Decimal("0"))
    wallet.deposit(Decimal("10"))
    with pytest.raises(ValueError, match="insufficient"):
        wallet.withdraw(Decimal("11"))
    wallet.withdraw(Decimal("10"))
    assert wallet.balance == 0


def test_domain_error_is_helix_error() -> None:
    """Domain errors are Helix errors with 422 status."""
    error = DomainError("nope")
    assert error.status == 422
    assert "domain" in error.problem_type
