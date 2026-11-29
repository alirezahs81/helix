"""Shared pytest fixtures for the Helix test suite."""

from __future__ import annotations

from decimal import Decimal
from typing import Any, ClassVar

import pytest

from helix.domain.aggregates import AggregateRoot
from helix.domain.commands import Command
from helix.domain.events import DomainEvent, EventRegistry
from helix.infrastructure.event_store import InMemoryEventStore
from helix.infrastructure.redis import InMemoryIdempotencyStore


class MoneyDeposited(DomainEvent):
    """Test event: money deposited."""

    aggregate_type: str = "Wallet"

    amount: str


class MoneyWithdrawn(DomainEvent):
    """Test event: money withdrawn."""

    aggregate_type: str = "Wallet"

    amount: str


class Wallet(AggregateRoot):
    """Minimal aggregate used by framework tests."""

    aggregate_type: ClassVar[str] = "Wallet"

    def __init__(self, aggregate_id: str) -> None:
        """Create an empty wallet.

        Args:
            aggregate_id: Wallet identifier.
        """
        super().__init__(aggregate_id)
        self.balance = Decimal("0")

    def deposit(self, amount: Decimal) -> None:
        """Deposit an amount.

        Args:
            amount: Positive amount to deposit.

        Raises:
            ValueError: If the amount is not positive.
        """
        if amount <= 0:
            msg = "amount must be positive"
            raise ValueError(msg)
        self.raise_event(MoneyDeposited(aggregate_id=self.id, amount=str(amount)))

    def withdraw(self, amount: Decimal) -> None:
        """Withdraw an amount if funds allow.

        Args:
            amount: Positive amount to withdraw.

        Raises:
            ValueError: On insufficient funds or invalid amount.
        """
        if amount <= 0:
            msg = "amount must be positive"
            raise ValueError(msg)
        if amount > self.balance:
            msg = "insufficient funds"
            raise ValueError(msg)
        self.raise_event(MoneyWithdrawn(aggregate_id=self.id, amount=str(amount)))

    def _apply_money_deposited(self, event: MoneyDeposited) -> None:
        """Apply a deposit event.

        Args:
            event: The event to apply.
        """
        self.balance += Decimal(event.amount)

    def _apply_money_withdrawn(self, event: MoneyWithdrawn) -> None:
        """Apply a withdrawal event.

        Args:
            event: The event to apply.
        """
        self.balance -= Decimal(event.amount)

    def _snapshot_state(self) -> dict[str, Any]:
        """Serialise wallet state.

        Returns:
            JSON-serialisable state.
        """
        return {"balance": str(self.balance)}

    def _restore_state(self, state: dict[str, Any]) -> None:
        """Restore wallet state.

        Args:
            state: Previously serialised state.
        """
        self.balance = Decimal(state["balance"])


class DepositCommand(Command):
    """Test command: deposit into a wallet."""

    aggregate_type: ClassVar[str] = "Wallet"

    amount: str


class WithdrawCommand(Command):
    """Test command: withdraw from a wallet."""

    aggregate_type: ClassVar[str] = "Wallet"

    amount: str


@pytest.fixture
def registry() -> EventRegistry:
    """Event registry with the test events registered.

    Returns:
        The registry.
    """
    return EventRegistry(MoneyDeposited, MoneyWithdrawn)


@pytest.fixture
def event_store(registry: EventRegistry) -> InMemoryEventStore:
    """In-memory event store.

    Args:
        registry: Event registry fixture.

    Returns:
        The store.
    """
    return InMemoryEventStore(registry)


@pytest.fixture
def idempotency_store() -> InMemoryIdempotencyStore:
    """In-memory idempotency store.

    Returns:
        The store.
    """
    return InMemoryIdempotencyStore()
