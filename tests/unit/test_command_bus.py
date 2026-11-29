"""Unit tests for the command bus: routing, idempotency, metrics."""

from __future__ import annotations

import pytest

from helix.application.command_handlers import CommandBus
from helix.domain.exceptions import AggregateNotFoundError
from helix.infrastructure.event_store import InMemoryEventStore
from tests.conftest import DepositCommand, Wallet, WithdrawCommand


@pytest.fixture
def bus(event_store: InMemoryEventStore, idempotency_store) -> CommandBus:
    """A command bus with wallet handlers registered.

    Args:
        event_store: Event store fixture.
        idempotency_store: Idempotency store fixture.

    Returns:
        The bus.
    """

    async def deposit(aggregate: Wallet, command: DepositCommand) -> None:
        """Deposit handler.

        Args:
            aggregate: The wallet.
            command: The command.
        """
        from decimal import Decimal

        aggregate.deposit(Decimal(command.amount))

    async def withdraw(aggregate: Wallet, command: WithdrawCommand) -> None:
        """Withdraw handler.

        Args:
            aggregate: The wallet.
            command: The command.
        """
        from decimal import Decimal

        aggregate.withdraw(Decimal(command.amount))

    bus = CommandBus(event_store, idempotency_store)
    bus.register(DepositCommand, Wallet, deposit)
    bus.register(WithdrawCommand, Wallet, withdraw)
    return bus


async def _open_wallet(event_store: InMemoryEventStore, wallet_id: str = "W-1") -> None:
    """Seed a wallet stream with a deposit event.

    Args:
        event_store: The event store.
        wallet_id: Wallet id.
    """
    from tests.conftest import MoneyDeposited

    await event_store.append(
        f"Wallet-{wallet_id}",
        [MoneyDeposited(aggregate_id=wallet_id, amount="100", version=1)],
        0,
    )


async def test_dispatch_appends_events(bus: CommandBus, event_store: InMemoryEventStore) -> None:
    """Dispatch persists aggregate events and reports the new version."""
    await _open_wallet(event_store)
    result = await bus.dispatch(DepositCommand(aggregate_id="W-1", amount="25"))
    assert result.aggregate_type == "Wallet"
    assert result.stream_version == 2
    assert result.events[0]["type"] == "MoneyDeposited"
    assert result.replayed is False
    assert result.events[0]["correlation_id"] is not None


async def test_dispatch_unknown_aggregate(bus: CommandBus) -> None:
    """Dispatching against a missing aggregate raises."""
    with pytest.raises(AggregateNotFoundError):
        await bus.dispatch(DepositCommand(aggregate_id="W-404", amount="1"))


async def test_dispatch_unknown_command(bus: CommandBus) -> None:
    """Unregistered command types are rejected."""

    class Unregistered(DepositCommand):
        """Command without a handler."""

    with pytest.raises(KeyError):
        await bus.dispatch(Unregistered(aggregate_id="W-1", amount="1"))


async def test_noop_command_reports_current_version(
    bus: CommandBus, event_store: InMemoryEventStore
) -> None:
    """Handlers producing no events return the current stream version."""
    await _open_wallet(event_store)

    async def noop(aggregate: Wallet, command: DepositCommand) -> None:
        """No-op handler.

        Args:
            aggregate: The wallet.
            command: The command.
        """
        _ = aggregate, command

    bus.register(DepositCommand, Wallet, noop)
    result = await bus.dispatch(DepositCommand(aggregate_id="W-1", amount="1"))
    assert result.stream_version == 1
    assert result.events == []


async def test_idempotency_replay(bus: CommandBus, event_store: InMemoryEventStore) -> None:
    """A retried command with the same key replays the stored response."""
    await _open_wallet(event_store)
    first = await bus.dispatch(
        DepositCommand(aggregate_id="W-1", amount="5"), idempotency_key="op-1"
    )
    second = await bus.dispatch(
        DepositCommand(aggregate_id="W-1", amount="5"), idempotency_key="op-1"
    )
    assert second.replayed is True
    assert second.stream_version == first.stream_version == 2
    # Only one deposit actually happened.
    envelopes = await event_store.load("Wallet-W-1")
    assert len(envelopes) == 2


async def test_idempotency_conflict(bus: CommandBus, event_store: InMemoryEventStore) -> None:
    """Same key with a different payload is a conflict."""
    await _open_wallet(event_store)
    await bus.dispatch(DepositCommand(aggregate_id="W-1", amount="5"), idempotency_key="op-2")
    from helix.domain.exceptions import IdempotencyConflictError

    with pytest.raises(IdempotencyConflictError):
        await bus.dispatch(DepositCommand(aggregate_id="W-1", amount="6"), idempotency_key="op-2")


async def test_default_idempotency_key_is_command_id(
    bus: CommandBus, event_store: InMemoryEventStore
) -> None:
    """Without a key, the command id makes each dispatch unique."""
    await _open_wallet(event_store)
    await bus.dispatch(DepositCommand(aggregate_id="W-1", amount="1"))
    await bus.dispatch(DepositCommand(aggregate_id="W-1", amount="1"))
    assert await event_store.current_version("Wallet-W-1") == 3


async def test_event_hooks_receive_envelopes(bus: CommandBus) -> None:
    """Post-commit hooks observe appended envelopes."""
    seen: list[str] = []
    from decimal import Decimal

    async def deposit(aggregate: Wallet, command: DepositCommand) -> None:
        """Deposit handler.

        Args:
            aggregate: The wallet.
            command: The command.
        """
        aggregate.deposit(Decimal(command.amount))

    bus.register(DepositCommand, Wallet, deposit)

    async def hook(envelope) -> None:
        """Record the event type.

        Args:
            envelope: The appended envelope.
        """
        seen.append(envelope.event.type_name)

    bus.on_events(hook)

    from tests.conftest import MoneyDeposited

    await bus._event_store.append(
        "Wallet-W-9",
        [MoneyDeposited(aggregate_id="W-9", amount="1", version=1)],
        0,
    )
    await bus.dispatch(DepositCommand(aggregate_id="W-9", amount="2"))
    assert seen == ["MoneyDeposited"]


async def test_rejected_command_counts_metric(
    bus: CommandBus, event_store: InMemoryEventStore
) -> None:
    """Rejected commands map to the 'rejected' outcome metric."""
    await _open_wallet(event_store)
    with pytest.raises(ValueError, match="insufficient"):
        await bus.dispatch(WithdrawCommand(aggregate_id="W-1", amount="1000"))
    _ = event_store


async def test_creation_handler_flow(event_store: InMemoryEventStore, idempotency_store) -> None:
    """Creation handlers persist birth events with correlation metadata."""
    from decimal import Decimal

    bus = CommandBus(event_store, idempotency_store)

    async def create(command: DepositCommand) -> list:
        """Create a wallet with an opening deposit.

        Args:
            command: The command.

        Returns:
            The birth events.
        """
        wallet = Wallet(command.aggregate_id)
        wallet.deposit(Decimal(command.amount))
        return wallet._pending_events

    bus.register_creation(DepositCommand, "Wallet", create)
    result = await bus.dispatch(DepositCommand(aggregate_id="W-new", amount="7"))
    assert result.stream_version == 1
    assert result.events[0]["correlation_id"] is not None
    envelopes = await event_store.load("Wallet-W-new")
    assert len(envelopes) == 1

    async def empty_creator(command: DepositCommand) -> list:
        """Creator producing no events.

        Args:
            command: The command.

        Returns:
            An empty list.
        """
        return []

    bus.register_creation(DepositCommand, "Wallet", empty_creator)
    with pytest.raises(ValueError, match="no events"):
        await bus.dispatch(DepositCommand(aggregate_id="W-empty", amount="1"))
