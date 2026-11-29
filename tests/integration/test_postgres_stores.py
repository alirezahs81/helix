"""Integration tests for the SQL-backed stores (SQLite backend).

The Postgres adapters are written against SQLAlchemy Core, so they run
against SQLite (aiosqlite) here. The same code paths run against real
PostgreSQL in docker-compose; see ``make test-integration``.
"""

from __future__ import annotations

import pytest
from sqlalchemy.ext.asyncio import create_async_engine

from helix.domain.events import EventRegistry
from helix.infrastructure.postgres import (
    PostgresEventStore,
    PostgresSnapshotStore,
    create_engine,
    create_tables,
    session_factory,
)
from tests.conftest import MoneyDeposited, MoneyWithdrawn


@pytest.fixture
def registry() -> EventRegistry:
    """Registry with test events.

    Returns:
        The registry.
    """
    return EventRegistry(MoneyDeposited, MoneyWithdrawn)


@pytest.fixture
async def engine(tmp_path):
    """SQLite engine on a temp file.

    Args:
        tmp_path: Pytest temp dir.

    Yields:
        The engine.
    """
    eng = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'helix.db'}")
    yield eng
    await eng.dispose()


@pytest.fixture
async def store(engine, registry) -> PostgresEventStore:
    """A SQL event store with tables created.

    Args:
        engine: Engine fixture.
        registry: Registry fixture.

    Returns:
        The store.
    """
    await create_tables(engine)
    return PostgresEventStore(engine, registry, session_factory(engine))


async def test_append_and_load(store: PostgresEventStore) -> None:
    """Append and reload events through the SQL store."""
    version = await store.append(
        "Wallet-W-1",
        [
            MoneyDeposited(aggregate_id="W-1", amount="10", version=1),
            MoneyWithdrawn(aggregate_id="W-1", amount="2", version=2),
        ],
        0,
    )
    assert version == 2
    envelopes = await store.load("Wallet-W-1")
    assert [e.event.amount for e in envelopes] == ["10", "2"]
    assert [e.global_position for e in envelopes] == [1, 2]


async def test_optimistic_concurrency(store: PostgresEventStore) -> None:
    """Version conflicts raise ConcurrencyError."""
    from helix.domain.exceptions import ConcurrencyError

    await store.append("Wallet-W-1", [MoneyDeposited(aggregate_id="W-1", amount="1", version=1)], 0)
    with pytest.raises(ConcurrencyError):
        await store.append(
            "Wallet-W-1",
            [MoneyDeposited(aggregate_id="W-1", amount="1", version=2)],
            0,
        )


async def test_load_until_and_all(store: PostgresEventStore) -> None:
    """Timestamp and global filters work on the SQL store."""
    await store.append("Wallet-W-1", [MoneyDeposited(aggregate_id="W-1", amount="1", version=1)], 0)
    await store.append("Wallet-W-2", [MoneyDeposited(aggregate_id="W-2", amount="1", version=1)], 0)
    envelopes = await store.load_all()
    assert len(envelopes) == 2
    assert await store.load_until("Wallet-W-1", envelopes[0].occurred_at) == envelopes[:1]
    assert await store.current_version("Wallet-W-1") == 1
    assert await store.global_position() == 2


async def test_snapshot_store_roundtrip(engine) -> None:
    """Snapshots upsert, load and delete through the SQL store."""
    from datetime import UTC, datetime

    from helix.domain.aggregates import Snapshot

    await create_tables(engine)
    store = PostgresSnapshotStore(session_factory(engine))
    snapshot = Snapshot(
        aggregate_type="Wallet",
        aggregate_id="W-1",
        version=5,
        created_at=datetime.now(UTC),
        state={"balance": "10"},
    )
    await store.save(snapshot)
    loaded = await store.load("Wallet", "W-1")
    assert loaded is not None and loaded.version == 5
    newer = snapshot.model_copy(update={"version": 6, "state": {"balance": "12"}})
    await store.save(newer)
    loaded = await store.load("Wallet", "W-1")
    assert loaded is not None and loaded.state["balance"] == "12"
    assert await store.delete("Wallet", "W-1") is True
    assert await store.load("Wallet", "W-1") is None
    assert await store.delete("Wallet", "W-1") is False


async def test_snapshot_store_rejects_older(engine) -> None:
    """Older snapshots cannot overwrite newer ones."""
    from datetime import UTC, datetime

    from helix.domain.aggregates import Snapshot
    from helix.domain.exceptions import SnapshotStoreError

    await create_tables(engine)
    store = PostgresSnapshotStore(session_factory(engine))
    snapshot = Snapshot(
        aggregate_type="Wallet",
        aggregate_id="W-1",
        version=5,
        created_at=datetime.now(UTC),
        state={},
    )
    await store.save(snapshot)
    with pytest.raises(SnapshotStoreError):
        await store.save(snapshot.model_copy(update={"version": 3}))


async def test_create_engine_postgres_url() -> None:
    """A postgres URL builds an asyncpg engine (not connected)."""
    engine = create_engine("postgresql+asyncpg://u:p@localhost:5432/db", pool_size=2)
    assert engine.url.drivername == "postgresql+asyncpg"
    await engine.dispose()


async def test_saga_sql_store(engine, tmp_path) -> None:
    """The SQL saga store persists state across instances."""
    from helix.application.sagas import SagaState, SagaStatus, SqlSagaStore

    await create_tables(engine)
    store = SqlSagaStore(engine)
    state = SagaState("s1", "TransferSaga")
    state.data["amount"] = "10"
    await store.save(state)
    loaded = await store.load("s1")
    assert loaded is not None and loaded.data["amount"] == "10"
    assert loaded.version == 1

    running = SagaState("s2", "TransferSaga", status=SagaStatus.COMPENSATING)
    done = SagaState("s3", "TransferSaga", status=SagaStatus.COMPLETED)
    await store.save(running)
    await store.save(done)
    ids = [s.saga_id for s in await store.find_running("TransferSaga")]
    assert sorted(ids) == ["s1", "s2"]

    assert await store.delete("s1") is True
    assert await store.load("s1") is None
