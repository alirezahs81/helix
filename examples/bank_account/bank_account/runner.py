"""Runnable Bank Account demo.

Runs the full pipeline without any external services: opens two accounts,
performs deposits/withdrawals, executes a successful transfer via the saga,
executes a failing transfer that is compensated, rebuilds the projection and
performs a temporal query.

Usage::

    make example
    # or: python -m bank_account.runner
"""

from __future__ import annotations

import asyncio

from bank_account.app import build_bank_app
from bank_account.domain import DepositFunds, OpenAccount, WithdrawFunds
from bank_account.projections import AccountSummaryProjection
from bank_account.saga import InitiateTransfer
from helix.config import Settings
from helix.observability.logging import configure_logging, get_logger

logger = get_logger("bank_account.runner")


async def main() -> None:
    """Run the end-to-end demo."""
    configure_logging("INFO")
    app = await build_bank_app(Settings())
    bus = app.state.helix.command_bus
    projections = app.state.helix.projections._projections
    summaries: AccountSummaryProjection = projections["account-summaries"]
    temporal = app.state.helix.temporal
    history = app.state.helix.history

    # 1. Open accounts.
    await bus.dispatch(OpenAccount(aggregate_id="ACC-1", owner="Alice", initial_balance="100"))
    await bus.dispatch(OpenAccount(aggregate_id="ACC-2", owner="Bob", initial_balance="10"))

    # 2. Deposit and withdraw.
    await bus.dispatch(DepositFunds(aggregate_id="ACC-1", amount="50"))
    await bus.dispatch(WithdrawFunds(aggregate_id="ACC-2", amount="5"))

    # 3. Successful transfer via the saga.
    await bus.dispatch(
        InitiateTransfer(aggregate_id="TRF-1", source="ACC-1", target="ACC-2", amount="30")
    )

    # 4. Failing transfer (target account lacks funds): saga compensates by
    #    refunding the withdrawal and marking the transfer failed.
    await bus.dispatch(
        InitiateTransfer(aggregate_id="TRF-2", source="ACC-2", target="ACC-1", amount="1000")
    )

    # 5. Read models.
    await app.state.helix.projections.catch_up()
    print("\n--- Read model (account-summaries projection) ---")
    for row in await summaries.list_accounts():
        print(row)

    # 6. Temporal query: Alice's balance after the opening deposit.
    events = await history.history("Account", "ACC-1")
    version_after_deposit = events[1]["version"]  # opened (1), deposited (2)
    state = await temporal.state_at("Account", "ACC-1", version=version_after_deposit)
    print("\n--- Temporal query (ACC-1 right after the deposit) ---")
    print(state["state"])

    print("\n--- Transfer processes ---")
    for transfer_id in ("TRF-1", "TRF-2"):
        tip = await app.state.helix.event_store.current_version(f"Transfer-{transfer_id}")
        state = await temporal.state_at("Transfer", transfer_id, version=tip)
        print(transfer_id, "->", state["state"]["status"])


if __name__ == "__main__":
    asyncio.run(main())
