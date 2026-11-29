"""PostgreSQL-backed adapters: event store, snapshot store, checkpoint tables.

The SQL is written against SQLAlchemy Core and works with any async backend:
``asyncpg`` in production and ``aiosqlite`` in the test suite. Tables are
created idempotently by :func:`create_tables`.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from helix.domain.aggregates import Snapshot
from helix.domain.events import DomainEvent, EventEnvelope, EventRegistry
from helix.domain.exceptions import ConcurrencyError, SnapshotStoreError
from helix.observability.logging import get_logger
from helix.observability.metrics import CONCURRENCY_VIOLATIONS_TOTAL

logger = get_logger(__name__)

METADATA = sa.MetaData()

EVENTS_TABLE = sa.Table(
    "helix_events",
    METADATA,
    sa.Column("global_position", sa.Integer, primary_key=True, autoincrement=True),
    sa.Column("stream_id", sa.String(255), nullable=False),
    sa.Column("version", sa.Integer, nullable=False),
    sa.Column("type", sa.String(255), nullable=False),
    sa.Column("data", sa.JSON, nullable=False),
    sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
    sa.UniqueConstraint("stream_id", "version", name="uq_stream_version"),
    sa.Index("ix_stream_id", "stream_id"),
)

SNAPSHOTS_TABLE = sa.Table(
    "helix_snapshots",
    METADATA,
    sa.Column("aggregate_type", sa.String(255), primary_key=True),
    sa.Column("aggregate_id", sa.String(255), primary_key=True),
    sa.Column("version", sa.Integer, nullable=False),
    sa.Column("state", sa.JSON, nullable=False),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
)

CHECKPOINTS_TABLE = sa.Table(
    "helix_projection_checkpoints",
    METADATA,
    sa.Column("projection", sa.String(255), primary_key=True),
    sa.Column("position", sa.Integer, nullable=False),
    sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
)

SAGAS_TABLE = sa.Table(
    "helix_sagas",
    METADATA,
    sa.Column("saga_id", sa.String(255), primary_key=True),
    sa.Column("saga_type", sa.String(255), nullable=False),
    sa.Column("status", sa.String(32), nullable=False),
    sa.Column("version", sa.Integer, nullable=False),
    sa.Column("state", sa.JSON, nullable=False),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
)

EVENT_IDEMPOTENCY_TABLE = sa.Table(
    "helix_command_idempotency",
    METADATA,
    sa.Column("key", sa.String(255), primary_key=True),
    sa.Column("payload_hash", sa.String(64), nullable=False),
    sa.Column("response", sa.JSON, nullable=False),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
)


def _utcnow() -> datetime:
    """Current UTC time."""
    return datetime.now(UTC)


def create_engine(database_url: str, *, pool_size: int = 10, max_overflow: int = 5) -> AsyncEngine:
    """Create an async SQLAlchemy engine.

    Args:
        database_url: Async database URL (``postgresql+asyncpg://`` or
            ``sqlite+aiosqlite://``).
        pool_size: Connection pool size (ignored for SQLite).
        max_overflow: Pool overflow size (ignored for SQLite).

    Returns:
        A configured async engine.
    """
    if database_url.startswith("sqlite"):
        return create_async_engine(database_url, echo=False)
    return create_async_engine(
        database_url,
        echo=False,
        pool_size=pool_size,
        max_overflow=max_overflow,
    )


def session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Create an async session factory for an engine.

    Args:
        engine: The SQLAlchemy async engine.

    Returns:
        A sessionmaker bound to the engine.
    """
    return async_sessionmaker(engine, expire_on_commit=False)


async def create_tables(engine: AsyncEngine) -> None:
    """Create all Helix tables (idempotent).

    Args:
        engine: The SQLAlchemy async engine to create tables on.
    """
    async with engine.begin() as conn:
        await conn.run_sync(METADATA.create_all)
    logger.info("database tables ensured")


class PostgresEventStore:
    """Production :class:`~helix.infrastructure.event_store.EventStore` on PostgreSQL.

    Optimistic concurrency is enforced by the unique ``(stream_id, version)``
    constraint; a violating insert is translated into a
    :class:`ConcurrencyError`.
    """

    def __init__(
        self,
        engine: AsyncEngine,
        registry: EventRegistry,
        session_maker: async_sessionmaker[AsyncSession],
    ) -> None:
        """Create the store.

        Args:
            engine: Async SQLAlchemy engine.
            registry: Registry used to (de)serialise events.
            session_maker: Session factory used for all reads/writes.
        """
        self._engine = engine
        self._registry = registry
        self._sessions = session_maker

    async def append(
        self,
        stream_id: str,
        events: list[DomainEvent],
        expected_version: int,
    ) -> int:
        """Append events with an optimistic concurrency check.

        Args:
            stream_id: Aggregate stream identifier.
            events: Events to append, in order.
            expected_version: Version the caller expects the stream at.

        Returns:
            The new current version of the stream.

        Raises:
            ConcurrencyError: On version mismatch or constraint violation.
        """
        async with self._sessions() as session:
            row = await session.execute(
                sa.select(sa.func.max(EVENTS_TABLE.c.version)).where(
                    EVENTS_TABLE.c.stream_id == stream_id
                )
            )
            actual = row.scalar_one() or 0
            if actual != expected_version:
                CONCURRENCY_VIOLATIONS_TOTAL.labels(aggregate_type=stream_id.split("-", 1)[0]).inc()
                raise ConcurrencyError(stream_id, expected_version, actual)
            for event in events:
                doc = self._registry.serialize(event)
                stmt = sa.insert(EVENTS_TABLE).values(
                    stream_id=stream_id,
                    version=event.version,
                    type=event.type_name,
                    data=doc,
                    occurred_at=event.occurred_at,
                )
                try:
                    await session.execute(stmt)
                except sa.exc.IntegrityError as exc:
                    await session.rollback()
                    CONCURRENCY_VIOLATIONS_TOTAL.labels(
                        aggregate_type=stream_id.split("-", 1)[0]
                    ).inc()
                    raise ConcurrencyError(stream_id, expected_version, actual) from exc
            await session.commit()
            return expected_version + len(events)

    async def load(self, stream_id: str, start_version: int = 1) -> list[EventEnvelope]:
        """Load events of a stream from ``start_version`` onwards.

        Args:
            stream_id: Aggregate stream identifier.
            start_version: First version to include (inclusive).

        Returns:
            Events in stream order.
        """
        async with self._sessions() as session:
            rows = (
                await session.execute(
                    sa.select(EVENTS_TABLE)
                    .where(EVENTS_TABLE.c.stream_id == stream_id)
                    .where(EVENTS_TABLE.c.version >= start_version)
                    .order_by(EVENTS_TABLE.c.version)
                )
            ).fetchall()
        return [self._envelope_from_row(row) for row in rows]

    async def load_until(self, stream_id: str, until: datetime) -> list[EventEnvelope]:
        """Load events recorded at or before ``until``.

        Args:
            stream_id: Aggregate stream identifier.
            until: Inclusive upper bound on ``occurred_at``.

        Returns:
            Events in stream order.
        """
        async with self._sessions() as session:
            rows = (
                await session.execute(
                    sa.select(EVENTS_TABLE)
                    .where(EVENTS_TABLE.c.stream_id == stream_id)
                    .where(EVENTS_TABLE.c.occurred_at <= until)
                    .order_by(EVENTS_TABLE.c.version)
                )
            ).fetchall()
        return [self._envelope_from_row(row) for row in rows]

    async def load_all(self, from_position: int = 0, limit: int = 1000) -> list[EventEnvelope]:
        """Load events across all streams in global order.

        Args:
            from_position: Exclusive lower bound on the global position.
            limit: Maximum number of events to return.

        Returns:
            Events ordered by global position.
        """
        async with self._sessions() as session:
            rows = (
                await session.execute(
                    sa.select(EVENTS_TABLE)
                    .where(EVENTS_TABLE.c.global_position > from_position)
                    .order_by(EVENTS_TABLE.c.global_position)
                    .limit(limit)
                )
            ).fetchall()
        return [self._envelope_from_row(row) for row in rows]

    async def current_version(self, stream_id: str) -> int:
        """Return the stream's current version, ``0`` when unknown.

        Args:
            stream_id: Aggregate stream identifier.

        Returns:
            Current version or ``0``.
        """
        async with self._sessions() as session:
            row = await session.execute(
                sa.select(sa.func.max(EVENTS_TABLE.c.version)).where(
                    EVENTS_TABLE.c.stream_id == stream_id
                )
            )
            return row.scalar_one() or 0

    async def global_position(self) -> int:
        """Return the current global position of the store.

        Returns:
            Highest assigned global position (``0`` when empty).
        """
        async with self._sessions() as session:
            row = await session.execute(sa.select(sa.func.max(EVENTS_TABLE.c.global_position)))
            return row.scalar_one() or 0

    def _envelope_from_row(self, row: sa.Row[Any]) -> EventEnvelope:
        """Build an envelope from a raw row.

        Args:
            row: Row from the events table.

        Returns:
            The deserialised envelope.

        Raises:
            ValueError: If the stored document cannot be deserialised.
        """
        event = self._registry.deserialize(dict(row.data))
        return EventEnvelope(
            stream_id=row.stream_id,
            global_position=row.global_position,
            event=event,
        )


class PostgresSnapshotStore:
    """PostgreSQL-backed :class:`~helix.infrastructure.snapshot_store.SnapshotStore`."""

    def __init__(self, session_maker: async_sessionmaker[AsyncSession]) -> None:
        """Create the store.

        Args:
            session_maker: Session factory used for reads/writes.
        """
        self._sessions = session_maker

    async def save(self, snapshot: Snapshot) -> None:
        """Upsert the snapshot of an aggregate.

        Args:
            snapshot: Snapshot to persist.

        Raises:
            SnapshotStoreError: If an older snapshot would overwrite a newer one.
        """
        async with self._sessions() as session:
            existing = await self.load(snapshot.aggregate_type, snapshot.aggregate_id)
            if existing is not None and existing.version > snapshot.version:
                raise SnapshotStoreError(
                    f"Refusing to overwrite snapshot at version {existing.version} "
                    f"with older version {snapshot.version}"
                )
            stmt = pg_insert(SNAPSHOTS_TABLE).values(
                aggregate_type=snapshot.aggregate_type,
                aggregate_id=snapshot.aggregate_id,
                version=snapshot.version,
                state=snapshot.state,
                created_at=snapshot.created_at,
            )
            stmt = stmt.on_conflict_do_update(
                index_elements=["aggregate_type", "aggregate_id"],
                set_={
                    "version": snapshot.version,
                    "state": snapshot.state,
                    "created_at": snapshot.created_at,
                },
            )
            try:
                await session.execute(stmt)
            except sa.exc.CompileError:
                # Non-postgres backend (tests): fall back to delete+insert.
                await session.rollback()
                await session.execute(
                    sa.delete(SNAPSHOTS_TABLE).where(
                        SNAPSHOTS_TABLE.c.aggregate_type == snapshot.aggregate_type,
                        SNAPSHOTS_TABLE.c.aggregate_id == snapshot.aggregate_id,
                    )
                )
                await session.execute(
                    sa.insert(SNAPSHOTS_TABLE).values(
                        aggregate_type=snapshot.aggregate_type,
                        aggregate_id=snapshot.aggregate_id,
                        version=snapshot.version,
                        state=snapshot.state,
                        created_at=snapshot.created_at,
                    )
                )
            await session.commit()

    async def load(self, aggregate_type: str, aggregate_id: str) -> Snapshot | None:
        """Load the latest snapshot of an aggregate.

        Args:
            aggregate_type: Aggregate type name.
            aggregate_id: Aggregate identifier.

        Returns:
            The snapshot or ``None``.
        """
        async with self._sessions() as session:
            row = (
                await session.execute(
                    sa.select(SNAPSHOTS_TABLE).where(
                        SNAPSHOTS_TABLE.c.aggregate_type == aggregate_type,
                        SNAPSHOTS_TABLE.c.aggregate_id == aggregate_id,
                    )
                )
            ).first()
        if row is None:
            return None
        return Snapshot(
            aggregate_type=row.aggregate_type,
            aggregate_id=row.aggregate_id,
            version=row.version,
            created_at=row.created_at,
            state=dict(row.state),
        )

    async def delete(self, aggregate_type: str, aggregate_id: str) -> bool:
        """Delete snapshots of an aggregate.

        Args:
            aggregate_type: Aggregate type name.
            aggregate_id: Aggregate identifier.

        Returns:
            ``True`` if a snapshot existed and was deleted.
        """
        async with self._sessions() as session:
            result = await session.execute(
                sa.delete(SNAPSHOTS_TABLE).where(
                    SNAPSHOTS_TABLE.c.aggregate_type == aggregate_type,
                    SNAPSHOTS_TABLE.c.aggregate_id == aggregate_id,
                )
            )
            await session.commit()
            deleted: int = result.rowcount  # type: ignore[attr-defined]
            return deleted > 0
