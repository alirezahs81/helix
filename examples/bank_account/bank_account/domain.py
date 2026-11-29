"""Bank account domain: aggregate, events and commands.

The ``Account`` aggregate enforces business invariants (overdraft limits,
closed accounts, non-negative amounts) and is fully event-sourced with
snapshot support.
"""

from __future__ import annotations

import re
from decimal import Decimal
from typing import Any, ClassVar

from pydantic import Field

from helix.domain.aggregates import AggregateRoot
from helix.domain.commands import Command, Query
from helix.domain.events import DomainEvent
from helix.domain.exceptions import DomainError

_ACCOUNT_ID_RE = re.compile(r"^ACC-[A-Za-z0-9_-]{3,}$")


class AccountEvent(DomainEvent):
    """Base class for account domain events."""

    aggregate_type: str = "Account"


class AccountOpened(AccountEvent):
    """A new account was opened."""

    owner: str
    initial_balance: str = "0"
    currency: str = "EUR"
    overdraft_limit: str = "0"


class Deposited(AccountEvent):
    """Funds were deposited into the account."""

    amount: str
    balance_after: str
    transfer_id: str | None = None


class Withdrawn(AccountEvent):
    """Funds were withdrawn from the account."""

    amount: str
    balance_after: str
    transfer_id: str | None = None


class AccountClosed(AccountEvent):
    """The account was closed."""

    balance_at_closure: str


def _require_positive(amount: str) -> Decimal:
    """Validate that an amount string is a positive decimal.

    Args:
        amount: Decimal amount as string.

    Returns:
        The parsed amount.

    Raises:
        DomainError: If the amount is not positive.
    """
    value = Decimal(amount)
    if value <= 0:
        msg = f"Amount must be positive, got {amount}"
        raise DomainError(msg)
    return value


class Account(AggregateRoot):
    """Event-sourced bank account aggregate.

    Attributes:
        owner: Account owner name.
        currency: Account currency.
        balance: Current balance.
        overdraft_limit: Maximum allowed negative balance.
        status: ``open`` or ``closed``.
    """

    aggregate_type: ClassVar[str] = "Account"

    def __init__(self, aggregate_id: str) -> None:
        """Create an uninitialised account.

        Args:
            aggregate_id: Account identifier.
        """
        super().__init__(aggregate_id)
        self.owner = ""
        self.currency = "EUR"
        self.balance = Decimal("0")
        self.overdraft_limit = Decimal("0")
        self.status = "unopened"

    # ------------------------------------------------------------------
    # Commands
    # ------------------------------------------------------------------

    def open(
        self,
        owner: str,
        *,
        initial_balance: Decimal,
        currency: str,
        overdraft_limit: Decimal,
    ) -> None:
        """Open the account (birth command).

        Args:
            owner: Owner name.
            initial_balance: Opening balance (may be zero).
            currency: Currency code.
            overdraft_limit: Allowed overdraft.

        Raises:
            DomainError: If already opened or the owner is invalid.
        """
        if self.status != "unopened":
            msg = f"Account {self.id} is already opened"
            raise DomainError(msg)
        if not owner or len(owner) < 2:
            msg = "Owner name must have at least 2 characters"
            raise DomainError(msg)
        if initial_balance < 0:
            msg = "Initial balance cannot be negative"
            raise DomainError(msg)
        if overdraft_limit < 0:
            msg = "Overdraft limit cannot be negative"
            raise DomainError(msg)
        self.raise_event(
            AccountOpened(
                aggregate_id=self.id,
                owner=owner,
                initial_balance=str(initial_balance),
                currency=currency,
                overdraft_limit=str(overdraft_limit),
            )
        )

    def deposit(self, amount: Decimal, *, transfer_id: str | None = None) -> None:
        """Deposit funds.

        Args:
            amount: Positive amount to deposit.
            transfer_id: Originating transfer, when part of a saga.

        Raises:
            DomainError: If the account is closed or the amount invalid.
        """
        _require_positive(str(amount))
        if self.status != "open":
            msg = f"Account {self.id} is not open (status: {self.status})"
            raise DomainError(msg)
        new_balance = self.balance + amount
        self.raise_event(
            Deposited(
                aggregate_id=self.id,
                amount=str(amount),
                balance_after=str(new_balance),
                transfer_id=transfer_id,
            )
        )

    def withdraw(self, amount: Decimal, *, transfer_id: str | None = None) -> None:
        """Withdraw funds.

        Args:
            amount: Positive amount to withdraw.
            transfer_id: Originating transfer, when part of a saga.

        Raises:
            DomainError: If the account is closed, the amount is invalid, or
                the withdrawal would exceed the overdraft limit.
        """
        _require_positive(str(amount))
        if self.status != "open":
            msg = f"Account {self.id} is not open (status: {self.status})"
            raise DomainError(msg)
        new_balance = self.balance - amount
        if new_balance < -self.overdraft_limit:
            msg = (
                f"Insufficient funds: balance {self.balance} would become "
                f"{new_balance}, overdraft limit is {self.overdraft_limit}"
            )
            raise DomainError(msg)
        self.raise_event(
            Withdrawn(
                aggregate_id=self.id,
                amount=str(amount),
                balance_after=str(new_balance),
                transfer_id=transfer_id,
            )
        )

    def close(self) -> None:
        """Close the account.

        Raises:
            DomainError: If the account is not open or balance is non-zero.
        """
        if self.status != "open":
            msg = f"Account {self.id} is not open (status: {self.status})"
            raise DomainError(msg)
        if self.balance != 0:
            msg = f"Account {self.id} cannot be closed with balance {self.balance}"
            raise DomainError(msg)
        self.raise_event(AccountClosed(aggregate_id=self.id, balance_at_closure="0"))

    # ------------------------------------------------------------------
    # Event application
    # ------------------------------------------------------------------

    def _apply_account_opened(self, event: AccountOpened) -> None:
        """Apply ``AccountOpened``.

        Args:
            event: The event to apply.
        """
        self.owner = event.owner
        self.currency = event.currency
        self.balance = Decimal(event.initial_balance)
        self.overdraft_limit = Decimal(event.overdraft_limit)
        self.status = "open"

    def _apply_deposited(self, event: Deposited) -> None:
        """Apply ``Deposited``.

        Args:
            event: The event to apply.
        """
        self.balance = Decimal(event.balance_after)

    def _apply_withdrawn(self, event: Withdrawn) -> None:
        """Apply ``Withdrawn``.

        Args:
            event: The event to apply.
        """
        self.balance = Decimal(event.balance_after)

    def _apply_account_closed(self, event: AccountClosed) -> None:
        """Apply ``AccountClosed``.

        Args:
            event: The event to apply.
        """
        self.status = "closed"

    # ------------------------------------------------------------------
    # Snapshots
    # ------------------------------------------------------------------

    def _snapshot_state(self) -> dict[str, Any]:
        """Serialise account state for snapshots and temporal queries.

        Returns:
            JSON-serialisable state.
        """
        return {
            "owner": self.owner,
            "currency": self.currency,
            "balance": str(self.balance),
            "overdraft_limit": str(self.overdraft_limit),
            "status": self.status,
        }

    def _restore_state(self, state: dict[str, Any]) -> None:
        """Restore account state from a snapshot.

        Args:
            state: Previously serialised state.
        """
        self.owner = state["owner"]
        self.currency = state["currency"]
        self.balance = Decimal(state["balance"])
        self.overdraft_limit = Decimal(state["overdraft_limit"])
        self.status = state["status"]


# ----------------------------------------------------------------------
# Commands
# ----------------------------------------------------------------------


class OpenAccount(Command):
    """Open a new account."""

    aggregate_type: ClassVar[str] = "Account"

    owner: str = Field(min_length=2)
    currency: str = "EUR"
    initial_balance: str = "0"
    overdraft_limit: str = "0"


class DepositFunds(Command):
    """Deposit funds into an account."""

    aggregate_type: ClassVar[str] = "Account"

    amount: str
    transfer_id: str | None = None


class WithdrawFunds(Command):
    """Withdraw funds from an account."""

    aggregate_type: ClassVar[str] = "Account"

    amount: str
    transfer_id: str | None = None


class CloseAccount(Command):
    """Close an account."""

    aggregate_type: ClassVar[str] = "Account"


class GetAccount(Query):
    """Query the current state of an account (read model)."""

    aggregate_id: str
