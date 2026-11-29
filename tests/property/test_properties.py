"""Property-based tests (Hypothesis) for core invariants."""

from __future__ import annotations

import contextlib
from decimal import Decimal

from hypothesis import given, settings
from hypothesis import strategies as st

from helix.domain.aggregates import Snapshot
from helix.domain.events import EventRegistry
from tests.conftest import MoneyDeposited, MoneyWithdrawn, Wallet

MONEY = st.integers(min_value=1, max_value=1000)


@given(st.lists(st.tuples(st.booleans(), MONEY), max_size=50))
@settings(max_examples=100, deadline=None)
def test_replay_equals_incremental_state(operations: list[tuple[bool, int]]) -> None:
    """Replaying events from scratch equals the incrementally-computed state."""
    incremental = Wallet("W-1")
    events: list[MoneyDeposited | MoneyWithdrawn] = []
    version = 0
    for is_withdrawal, amount in operations:
        value = Decimal(amount)
        try:
            if is_withdrawal:
                incremental.withdraw(value)
                version += 1
                events.append(
                    MoneyWithdrawn(aggregate_id="W-1", amount=str(value), version=version)
                )
            else:
                incremental.deposit(value)
                version += 1
                events.append(
                    MoneyDeposited(aggregate_id="W-1", amount=str(value), version=version)
                )
        except ValueError:
            continue

    replayed = Wallet.from_events(events, "W-1") if events else Wallet("W-1")
    assert replayed.balance == incremental.balance
    assert replayed.version == incremental.version


@given(st.lists(MONEY, min_size=1, max_size=30))
@settings(max_examples=50, deadline=None)
def test_snapshot_restores_identical_state(deposits: list[int]) -> None:
    """Snapshot + subsequent events yields the same state as full replay."""
    wallet = Wallet("W-1")
    events: list[MoneyDeposited] = []
    for i, amount in enumerate(deposits):
        wallet.deposit(Decimal(amount))
        events.append(MoneyDeposited(aggregate_id="W-1", amount=str(amount), version=i + 1))
        if (i + 1) % 5 == 0:
            snapshot = wallet.take_snapshot()
            restored = Wallet.from_snapshot(snapshot)
            tail = events[snapshot.version :]
            for event in tail:
                restored._apply(event)
            restored._pending_events = []
            assert restored.balance == wallet.balance
            assert restored.version == wallet.version


@given(
    amount=st.decimals(min_value=0.01, max_value=10000, places=2),
    version=st.integers(min_value=1, max_value=1000),
)
def test_event_serialisation_roundtrip(amount: Decimal, version: int) -> None:
    """Events survive serialisation roundtrips for arbitrary amounts."""
    registry = EventRegistry(MoneyDeposited)
    event = MoneyDeposited(
        aggregate_id="W-1", amount=str(amount), version=version, metadata={"k": "v"}
    )
    doc = registry.serialize(event)
    restored = registry.deserialize(doc)
    assert restored.model_dump(mode="json") == event.model_dump(mode="json")
    assert restored.version == version


@given(st.lists(MONEY, min_size=1, max_size=20))
def test_temporal_state_matches_prefix_sum(deposits: list[int]) -> None:
    """State at version N equals the prefix sum of the first N deposits."""
    wallet = Wallet("W-1")
    events = []
    expected: list[Decimal] = []
    total = Decimal(0)
    for i, amount in enumerate(deposits):
        wallet.deposit(Decimal(amount))
        total += Decimal(amount)
        expected.append(total)
        events.append(MoneyDeposited(aggregate_id="W-1", amount=str(amount), version=i + 1))
    for i, expected_balance in enumerate(expected):
        snapshot_state = Wallet.from_events(events[: i + 1], "W-1")
        assert snapshot_state.balance == expected_balance
        _ = Snapshot  # imported for parity with other modules


@given(st.data(), st.integers(min_value=1, max_value=5))
def test_withdrawal_invariant_preserved(data, _n: int) -> None:
    """Withdrawals never produce a negative balance."""
    wallet = Wallet("W-1")
    deposits = data.draw(st.lists(MONEY, min_size=1, max_size=10))
    for amount in deposits:
        wallet.deposit(Decimal(amount))
    withdrawal = data.draw(st.integers(min_value=1, max_value=10_000))
    with contextlib.suppress(ValueError):
        wallet.withdraw(Decimal(withdrawal))
    assert wallet.balance >= 0
