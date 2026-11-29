"""Money transfer saga: cross-aggregate coordination with compensation.

Flow::

    InitiateTransfer (command, on the Transfer process aggregate)
      -> TransferInitiated (event)
        -> saga dispatches WithdrawFunds(source)
          -> FundsWithdrawn(transfer_id=...)
            -> saga dispatches DepositFunds(target)
              -> FundsDeposited(transfer_id=...)
                -> saga dispatches CompleteTransfer
                  -> TransferCompleted (event)  [saga finishes]

If any step fails, the saga compensates: a completed withdrawal is refunded
to the source account and the transfer is marked failed.
"""

from __future__ import annotations

import re
from decimal import Decimal
from typing import TYPE_CHECKING, Any, ClassVar

from helix.application.sagas import Saga, SagaState
from helix.domain.aggregates import AggregateRoot
from helix.domain.commands import Command
from helix.domain.events import DomainEvent
from helix.domain.exceptions import DomainError

if TYPE_CHECKING:
    from helix.domain.events import EventEnvelope

_TRANSFER_ID_RE = re.compile(r"^TRF-[A-Za-z0-9_-]{3,}$")


class TransferEvent(DomainEvent):
    """Base class for transfer process events."""

    aggregate_type: str = "Transfer"


class TransferInitiated(TransferEvent):
    """A transfer process was started."""

    source: str
    target: str
    amount: str


class TransferCompleted(TransferEvent):
    """The transfer finished successfully."""

    source: str
    target: str
    amount: str


class TransferFailed(TransferEvent):
    """The transfer failed and was compensated."""

    reason: str


class Transfer(AggregateRoot):
    """Event-sourced process aggregate tracking one money transfer."""

    aggregate_type: ClassVar[str] = "Transfer"

    def __init__(self, aggregate_id: str) -> None:
        """Create an uninitialised transfer.

        Args:
            aggregate_id: Transfer identifier.
        """
        super().__init__(aggregate_id)
        self.source = ""
        self.target = ""
        self.amount = Decimal("0")
        self.status = "unstarted"

    def initiate(self, source: str, target: str, amount: Decimal) -> None:
        """Start the transfer process.

        Args:
            source: Source account id.
            target: Target account id.
            amount: Amount to move.

        Raises:
            DomainError: On validation failures.
        """
        if self.status != "unstarted":
            msg = f"Transfer {self.id} already started"
            raise DomainError(msg)
        if source == target:
            msg = "Source and target accounts must differ"
            raise DomainError(msg)
        if amount <= 0:
            msg = "Transfer amount must be positive"
            raise DomainError(msg)
        self.raise_event(
            TransferInitiated(
                aggregate_id=self.id, source=source, target=target, amount=str(amount)
            )
        )

    def complete(self) -> None:
        """Mark the transfer completed.

        Raises:
            DomainError: If the transfer is not in progress.
        """
        if self.status != "in_progress":
            msg = f"Transfer {self.id} is not in progress (status: {self.status})"
            raise DomainError(msg)
        self.raise_event(
            TransferCompleted(
                aggregate_id=self.id,
                source=self.source,
                target=self.target,
                amount=str(self.amount),
            )
        )

    def fail(self, reason: str) -> None:
        """Mark the transfer failed.

        Args:
            reason: Why the transfer failed.

        Raises:
            DomainError: If the transfer is not in progress.
        """
        if self.status != "in_progress":
            msg = f"Transfer {self.id} is not in progress (status: {self.status})"
            raise DomainError(msg)
        self.raise_event(TransferFailed(aggregate_id=self.id, reason=reason))

    def _apply_transfer_initiated(self, event: TransferInitiated) -> None:
        """Apply ``TransferInitiated``.

        Args:
            event: The event to apply.
        """
        self.source = event.source
        self.target = event.target
        self.amount = Decimal(event.amount)
        self.status = "in_progress"

    def _apply_transfer_completed(self, event: TransferCompleted) -> None:
        """Apply ``TransferCompleted``.

        Args:
            event: The event to apply.
        """
        self.status = "completed"

    def _apply_transfer_failed(self, event: TransferFailed) -> None:
        """Apply ``TransferFailed``.

        Args:
            event: The event to apply.
        """
        self.status = "failed"

    def _snapshot_state(self) -> dict[str, Any]:
        """Serialise transfer state.

        Returns:
            JSON-serialisable state.
        """
        return {
            "source": self.source,
            "target": self.target,
            "amount": str(self.amount),
            "status": self.status,
        }

    def _restore_state(self, state: dict[str, Any]) -> None:
        """Restore transfer state from a snapshot.

        Args:
            state: Previously serialised state.
        """
        self.source = state["source"]
        self.target = state["target"]
        self.amount = Decimal(state["amount"])
        self.status = state["status"]


class InitiateTransfer(Command):
    """Command: start a money transfer (creates the Transfer aggregate)."""

    aggregate_type: ClassVar[str] = "Transfer"

    source: str
    target: str
    amount: str


class CompleteTransfer(Command):
    """Command: mark a transfer completed."""

    aggregate_type: ClassVar[str] = "Transfer"


class MarkTransferFailed(Command):
    """Command: mark a transfer failed after compensation."""

    aggregate_type: ClassVar[str] = "Transfer"

    reason: str


class TransferSaga(Saga):
    """Orchestrates withdraw-then-deposit across two accounts.

    Compensation: when the deposit side fails, the completed withdrawal is
    refunded to the source account and the transfer is marked failed.
    """

    saga_type = "TransferSaga"

    @property
    def starts_with(self) -> tuple[type, ...]:
        """Event types that start this saga."""
        return (TransferInitiated,)

    @property
    def handles(self) -> tuple[type, ...]:
        """Event types handled while running."""
        from bank_account.domain import Deposited, Withdrawn

        return (TransferCompleted, TransferFailed, Withdrawn, Deposited)

    def start(self, envelope: EventEnvelope, state: SagaState) -> list[Any]:
        """Start the saga: withdraw from the source account.

        Args:
            envelope: The ``TransferInitiated`` envelope.
            state: Fresh saga state.

        Returns:
            The initial withdrawal command.
        """
        from bank_account.domain import WithdrawFunds

        event = envelope.event
        state.data["transfer_id"] = event.aggregate_id
        state.data["source"] = event.source
        state.data["target"] = event.target
        state.data["amount"] = event.amount
        return [
            WithdrawFunds(
                aggregate_id=event.source,
                amount=event.amount,
                transfer_id=event.aggregate_id,
                correlation_id=event.correlation_id,
            )
        ]

    def handle(self, envelope: EventEnvelope, state: SagaState) -> list[Any]:
        """Advance the saga based on account and transfer events.

        Args:
            envelope: The event envelope.
            state: The saga's persistent state.

        Returns:
            The next commands to dispatch (empty when waiting).

        Raises:
            DomainError: If a transfer-terminal event arrives twice.
        """
        from bank_account.domain import Deposited, DepositFunds, Withdrawn

        event = envelope.event
        transfer_id = state.data.get("transfer_id")
        if transfer_id is None or not transfer_id.startswith("TRF-"):
            return []
        if isinstance(event, Withdrawn) and event.transfer_id == transfer_id:
            state.data["withdrawn"] = True
            return [
                DepositFunds(
                    aggregate_id=state.data["target"],
                    amount=state.data["amount"],
                    transfer_id=transfer_id,
                    correlation_id=event.correlation_id,
                )
            ]
        if isinstance(event, Deposited) and event.transfer_id == transfer_id:
            state.data["deposited"] = True
            return [
                CompleteTransfer(
                    aggregate_id=transfer_id,
                    correlation_id=event.correlation_id,
                )
            ]
        if isinstance(event, (TransferCompleted, TransferFailed)):
            return []
        return []

    def compensate(self, state: SagaState) -> list[Any]:
        """Undo completed work when the saga fails.

        Args:
            state: The saga's persistent state.

        Returns:
            Compensation commands (possibly empty).
        """
        from bank_account.domain import DepositFunds

        commands: list[Any] = []
        if state.data.get("withdrawn") and not state.data.get("deposited"):
            # Refund the withdrawal back to the source account.
            commands.append(
                DepositFunds(
                    aggregate_id=state.data["source"],
                    amount=state.data["amount"],
                    transfer_id=None,
                )
            )
        transfer_id = state.data.get("transfer_id")
        if transfer_id and not state.data.get("deposited"):
            reason = state.data.get("failure_reason", "saga step failed")
            commands.append(MarkTransferFailed(aggregate_id=transfer_id, reason=reason))
        return commands

    def is_finished(self, state: SagaState) -> bool:
        """The saga finishes once both legs are done.

        Args:
            state: The saga's persistent state.

        Returns:
            ``True`` when terminal.
        """
        return bool(state.data.get("deposited"))


__all__ = [
    "CompleteTransfer",
    "InitiateTransfer",
    "MarkTransferFailed",
    "Transfer",
    "TransferCompleted",
    "TransferEvent",
    "TransferFailed",
    "TransferInitiated",
    "TransferSaga",
]
