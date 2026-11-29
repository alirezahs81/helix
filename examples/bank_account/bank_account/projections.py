"""Bank account read models (projections).

``AccountSummaryProjection`` maintains a denormalised ``account_summaries``
table updated from the global event log. It demonstrates checkpointed
catch-up and full rebuilds.
"""

from __future__ import annotations

from typing import Any

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine

from helix.domain.events import EventEnvelope
from helix.infrastructure.projections import Projection
from helix.observability.logging import get_logger

logger = get_logger(__name__)

SUMMARIES_METADATA = sa.MetaData()

ACCOUNT_SUMMARIES_TABLE = sa.Table(
    "account_summaries",
    SUMMARIES_METADATA,
    sa.Column("account_id", sa.String(255), primary_key=True),
    sa.Column("owner", sa.String(255), nullable=False),
    sa.Column("currency", sa.String(8), nullable=False),
    sa.Column("balance", sa.String(64), nullable=False),
    sa.Column("status", sa.String(16), nullable=False),
    sa.Column("deposit_count", sa.Integer, nullable=False, default=0),
    sa.Column("withdrawal_count", sa.Integer, nullable=False, default=0),
    sa.Column("updated_at_version", sa.Integer, nullable=False),
)


class AccountSummaryProjection(Projection):
    """Read model: one row per account with balance and activity counters."""

    name = "account-summaries"

    def __init__(self, engine: AsyncEngine) -> None:
        """Create the projection.

        Args:
            engine: SQLAlchemy async engine backing the read model table.
        """
        self.name = "account-summaries"
        self._engine = engine
        super().__init__()

    @property
    def handles(self) -> tuple[type, ...]:
        """Event types consumed by this projection."""
        from bank_account.domain import AccountClosed, AccountOpened, Deposited, Withdrawn

        return (AccountOpened, Deposited, Withdrawn, AccountClosed)

    async def _ensure_table(self) -> None:
        """Create the read model table if missing."""
        async with self._engine.begin() as conn:
            await conn.run_sync(SUMMARIES_METADATA.create_all)

    async def apply(self, envelope: EventEnvelope) -> None:
        """Apply an event to the summary read model.

        Args:
            envelope: The appended event envelope.
        """
        await self._ensure_table()
        event = envelope.event
        account_id = event.aggregate_id
        async with self._engine.begin() as conn:
            row = (
                await conn.execute(
                    sa.select(ACCOUNT_SUMMARIES_TABLE).where(
                        ACCOUNT_SUMMARIES_TABLE.c.account_id == account_id
                    )
                )
            ).first()
            if row is None:
                await conn.execute(
                    sa.insert(ACCOUNT_SUMMARIES_TABLE).values(
                        account_id=account_id,
                        owner="",
                        currency="EUR",
                        balance="0",
                        status="unopened",
                        deposit_count=0,
                        withdrawal_count=0,
                        updated_at_version=event.version,
                    )
                )
                row = None
            values = self._derive(event, row)
            await conn.execute(
                sa.update(ACCOUNT_SUMMARIES_TABLE)
                .where(ACCOUNT_SUMMARIES_TABLE.c.account_id == account_id)
                .values(**values, updated_at_version=event.version)
            )

    def _derive(self, event: Any, row: Any) -> dict[str, Any]:
        """Derive the new column values from an event.

        Args:
            event: The applied domain event.
            row: The current read-model row (may be ``None``).

        Returns:
            Column values to write.
        """
        from bank_account.domain import AccountClosed, AccountOpened, Deposited, Withdrawn

        values: dict[str, Any] = {}
        if isinstance(event, AccountOpened):
            values.update(owner=event.owner, currency=event.currency, status="open")
            values["balance"] = event.initial_balance
        elif isinstance(event, Deposited):
            values["balance"] = event.balance_after
            values["deposit_count"] = (row.deposit_count if row else 0) + 1
        elif isinstance(event, Withdrawn):
            values["balance"] = event.balance_after
            values["withdrawal_count"] = (row.withdrawal_count if row else 0) + 1
        elif isinstance(event, AccountClosed):
            values["status"] = "closed"
            values["balance"] = event.balance_at_closure
        return values

    async def reset(self) -> None:
        """Clear the read model (full rebuild)."""
        await self._ensure_table()
        async with self._engine.begin() as conn:
            await conn.execute(sa.delete(ACCOUNT_SUMMARIES_TABLE))
        logger.info("account summaries reset")

    async def get_account(self, account_id: str) -> dict[str, Any] | None:
        """Read one account row from the read model.

        Args:
            account_id: The account identifier.

        Returns:
            The row as a dict, or ``None``.
        """
        await self._ensure_table()
        async with self._engine.connect() as conn:
            row = (
                await conn.execute(
                    sa.select(ACCOUNT_SUMMARIES_TABLE).where(
                        ACCOUNT_SUMMARIES_TABLE.c.account_id == account_id
                    )
                )
            ).first()
        if row is None:
            return None
        return {
            "account_id": row.account_id,
            "owner": row.owner,
            "currency": row.currency,
            "balance": row.balance,
            "status": row.status,
            "deposit_count": row.deposit_count,
            "withdrawal_count": row.withdrawal_count,
            "version": row.updated_at_version,
        }

    async def list_accounts(self) -> list[dict[str, Any]]:
        """List all account rows.

        Returns:
            All rows ordered by account id.
        """
        await self._ensure_table()
        async with self._engine.connect() as conn:
            rows = (
                await conn.execute(
                    sa.select(ACCOUNT_SUMMARIES_TABLE).order_by(
                        ACCOUNT_SUMMARIES_TABLE.c.account_id
                    )
                )
            ).fetchall()
        return [
            {
                "account_id": row.account_id,
                "owner": row.owner,
                "currency": row.currency,
                "balance": row.balance,
                "status": row.status,
                "deposit_count": row.deposit_count,
                "withdrawal_count": row.withdrawal_count,
                "version": row.updated_at_version,
            }
            for row in rows
        ]
