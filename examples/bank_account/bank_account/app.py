"""Bank Account API wiring.

``build_bank_app`` assembles the full Helix runtime for the bank domain:
event store, idempotency, command/query handlers, the transfer saga,
projections and the REST routes.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncEngine

from bank_account.domain import (
    Account,
    AccountClosed,
    AccountOpened,
    CloseAccount,
    Deposited,
    DepositFunds,
    OpenAccount,
    WithdrawFunds,
    Withdrawn,
)
from bank_account.projections import AccountSummaryProjection
from bank_account.saga import (
    CompleteTransfer,
    InitiateTransfer,
    MarkTransferFailed,
    Transfer,
    TransferCompleted,
    TransferFailed,
    TransferInitiated,
    TransferSaga,
)
from helix.api.dependencies import HelixContext, get_context
from helix.api.main import create_app
from helix.api.schemas import CommandAccepted
from helix.application.command_handlers import CommandBus
from helix.application.sagas import InMemorySagaStore, SagaOrchestrator
from helix.config import Settings
from helix.domain.events import EventRegistry
from helix.domain.exceptions import HelixError
from helix.infrastructure.event_store import EventStore
from helix.infrastructure.postgres import PostgresEventStore, session_factory
from helix.infrastructure.projections import ProjectionRunner
from helix.infrastructure.redis import IdempotencyStore, InMemoryIdempotencyStore

ALL_EVENTS = (
    AccountOpened,
    Deposited,
    Withdrawn,
    AccountClosed,
    TransferInitiated,
    TransferCompleted,
    TransferFailed,
)
ALL_AGGREGATES = (Account, Transfer)
ALL_COMMANDS = (
    OpenAccount,
    DepositFunds,
    WithdrawFunds,
    CloseAccount,
    InitiateTransfer,
    CompleteTransfer,
    MarkTransferFailed,
)


# ----------------------------------------------------------------------
# Command handlers
# ----------------------------------------------------------------------


async def handle_open_account(command: OpenAccount) -> list[Any]:
    """Creation handler: open a new account.

    Args:
        command: The ``OpenAccount`` command.
        bus: The command bus (unused).

    Returns:
        The birth event of the account.
    """
    account = Account(command.aggregate_id)
    account.open(
        command.owner,
        initial_balance=Decimal(command.initial_balance),
        currency=command.currency,
        overdraft_limit=Decimal(command.overdraft_limit),
    )
    return account._pending_events


async def handle_deposit(aggregate: Account, command: DepositFunds) -> None:
    """Mutation handler: deposit funds.

    Args:
        aggregate: The rehydrated account.
        command: The ``DepositFunds`` command.
    """
    aggregate.deposit(Decimal(command.amount), transfer_id=command.transfer_id)


async def handle_withdraw(aggregate: Account, command: WithdrawFunds) -> None:
    """Mutation handler: withdraw funds.

    Args:
        aggregate: The rehydrated account.
        command: The ``WithdrawFunds`` command.
    """
    aggregate.withdraw(Decimal(command.amount), transfer_id=command.transfer_id)


async def handle_close(aggregate: Account, command: CloseAccount) -> None:
    """Mutation handler: close the account.

    Args:
        aggregate: The rehydrated account.
        command: The ``CloseAccount`` command.
    """
    aggregate.close()


async def handle_initiate_transfer(command: InitiateTransfer) -> list[Any]:
    """Creation handler: start a transfer process.

    Args:
        command: The ``InitiateTransfer`` command.
        bus: The command bus (unused).

    Returns:
        The birth event of the transfer.
    """
    transfer = Transfer(command.aggregate_id)
    transfer.initiate(command.source, command.target, Decimal(command.amount))
    return transfer._pending_events


async def handle_complete_transfer(aggregate: Transfer, command: CompleteTransfer) -> None:
    """Mutation handler: complete a transfer.

    Args:
        aggregate: The rehydrated transfer.
        command: The ``CompleteTransfer`` command.
    """
    aggregate.complete()


async def handle_mark_failed(aggregate: Transfer, command: MarkTransferFailed) -> None:
    """Mutation handler: mark a transfer failed.

    Args:
        aggregate: The rehydrated transfer.
        command: The ``MarkTransferFailed`` command.
    """
    aggregate.fail(command.reason)


# ----------------------------------------------------------------------
# Bank-specific REST routes
# ----------------------------------------------------------------------


def build_bank_router() -> APIRouter:
    """Build the bank-specific REST routes.

    Returns:
        The bank router.
    """

    router = APIRouter(prefix="/accounts", tags=["banking"])

    @router.post("/transfers", response_model=CommandAccepted)
    async def initiate_transfer(
        body: dict[str, Any],
        context: HelixContext = Depends(get_context),
    ) -> CommandAccepted:
        """Start a money transfer between two accounts (saga)."""
        command = InitiateTransfer(
            aggregate_id=body["transfer_id"],
            **{k: v for k, v in body.items() if k != "transfer_id"},
        )
        result = await context.command_bus.dispatch(command)
        return CommandAccepted(**result.to_response())

    @router.get("/transfers/{transfer_id}")
    async def get_transfer(
        transfer_id: str,
        context: HelixContext = Depends(get_context),
    ) -> dict[str, Any]:
        """Current state of a transfer process."""
        version = await context.event_store.current_version(f"Transfer-{transfer_id}")
        if version == 0:
            raise HTTPException(status_code=404, detail=f"Transfer {transfer_id!r} not found")
        state = await context.temporal.state_at("Transfer", transfer_id, version=version)
        return state

    @router.post("/{account_id}", response_model=CommandAccepted)
    async def open_account(
        account_id: str,
        body: dict[str, Any],
        context: HelixContext = Depends(get_context),
    ) -> CommandAccepted:
        """Open a new bank account."""
        try:
            command = OpenAccount(aggregate_id=account_id, **body)
        except ValidationError as exc:
            raise HelixError(
                "Invalid account payload",
                status=422,
                problem_type="https://helix.dev/errors/validation",
                title="Request validation failed",
                errors=[
                    {
                        "field": ".".join(str(p) for p in e.get("loc", ()) if p != "body"),
                        "message": e.get("msg"),
                    }
                    for e in exc.errors()
                ],
            ) from None
        result = await context.command_bus.dispatch(command)
        return CommandAccepted(**result.to_response())

    @router.get("/{account_id}")
    async def get_account(
        account_id: str,
        context: HelixContext = Depends(get_context),
    ) -> dict[str, Any]:
        """Read an account from the ``account-summaries`` projection."""
        projection = context.projections._projections.get("account-summaries")
        if not isinstance(projection, AccountSummaryProjection):
            raise HTTPException(status_code=503, detail="Projection not available")
        row = await projection.get_account(account_id)
        if row is None:
            raise HTTPException(status_code=404, detail=f"Account {account_id!r} not found")
        return row

    @router.get("")
    async def list_accounts(context: HelixContext = Depends(get_context)) -> list[dict[str, Any]]:
        """List all accounts from the projection."""
        projection = context.projections._projections.get("account-summaries")
        if not isinstance(projection, AccountSummaryProjection):
            raise HTTPException(status_code=503, detail="Projection not available")
        return await projection.list_accounts()

    @router.post("/{account_id}/deposit", response_model=CommandAccepted)
    async def deposit(
        account_id: str,
        body: dict[str, Any],
        context: HelixContext = Depends(get_context),
    ) -> CommandAccepted:
        """Deposit funds into an account."""
        command = DepositFunds(aggregate_id=account_id, **body)
        result = await context.command_bus.dispatch(command)
        return CommandAccepted(**result.to_response())

    @router.post("/{account_id}/withdraw", response_model=CommandAccepted)
    async def withdraw(
        account_id: str,
        body: dict[str, Any],
        context: HelixContext = Depends(get_context),
    ) -> CommandAccepted:
        """Withdraw funds from an account."""
        command = WithdrawFunds(aggregate_id=account_id, **body)
        result = await context.command_bus.dispatch(command)
        return CommandAccepted(**result.to_response())

    @router.post("/{account_id}/close", response_model=CommandAccepted)
    async def close_account(
        account_id: str,
        context: HelixContext = Depends(get_context),
    ) -> CommandAccepted:
        """Close an account."""
        result = await context.command_bus.dispatch(CloseAccount(aggregate_id=account_id))
        return CommandAccepted(**result.to_response())

    return router


# ----------------------------------------------------------------------
# Application factory
# ----------------------------------------------------------------------


async def build_bank_app(
    settings: Settings | None = None,
    *,
    engine: AsyncEngine | None = None,
    event_store: EventStore | None = None,
    idempotency_store: IdempotencyStore | None = None,
) -> Any:
    """Build the fully wired Bank Account FastAPI application.

    Args:
        settings: Runtime settings; sensible defaults when omitted.
        engine: SQLAlchemy engine (defaults to in-memory SQLite).
        event_store: Event store (defaults to ``PostgresEventStore`` on the
            given engine, which also works with SQLite for tests).
        idempotency_store: Idempotency store (defaults to in-memory).

    Returns:
        The FastAPI application.
    """
    from helix.infrastructure.postgres import create_engine as create_sql_engine

    settings = settings or Settings()
    engine = engine or create_sql_engine("sqlite+aiosqlite://")
    registry = EventRegistry(*ALL_EVENTS)

    if event_store is None:
        sessions = session_factory(engine)
        event_store = PostgresEventStore(engine, registry, sessions)
    idempotency = idempotency_store or InMemoryIdempotencyStore()

    projections: list[Any] = [AccountSummaryProjection(engine)]
    saga_orchestrator = SagaOrchestrator([TransferSaga()], InMemorySagaStore(), None)

    app = create_app(
        settings,
        event_store=event_store,
        idempotency_store=idempotency,
        registry=registry,
        aggregates=list(ALL_AGGREGATES),
        commands=list(ALL_COMMANDS),
        projections=projections,
        engine=engine,
        extra_routers=[build_bank_router()],
    )

    bus: CommandBus = app.state.helix.command_bus
    bus.register_creation(OpenAccount, "Account", handle_open_account)
    bus.register(DepositFunds, Account, handle_deposit)
    bus.register(WithdrawFunds, Account, handle_withdraw)
    bus.register(CloseAccount, Account, handle_close)
    bus.register_creation(InitiateTransfer, "Transfer", handle_initiate_transfer)
    bus.register(CompleteTransfer, Transfer, handle_complete_transfer)
    bus.register(MarkTransferFailed, Transfer, handle_mark_failed)

    saga_orchestrator._dispatch = bus.dispatch
    bus.on_events(saga_orchestrator.on_event)

    runner: ProjectionRunner = app.state.helix.projections

    async def _update_projections(envelope: Any) -> None:
        """Catch up projections after every appended event.

        Args:
            envelope: The appended envelope (unused).
        """
        _ = envelope
        await runner.catch_up()

    bus.on_events(_update_projections)
    await runner.catch_up()

    return app
