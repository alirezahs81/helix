"""Integration tests against real PostgreSQL and Redis.

These tests are marked ``integration`` and skip automatically unless the
services are reachable. Run them after ``docker-compose up -d postgres redis``.
"""

from __future__ import annotations

import os

import pytest

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.getenv("HELIX_TEST_PG_DSN") is None and os.getenv("CI") is None,
        reason="real-service integration tests require HELIX_TEST_PG_DSN (docker-compose up)",
    ),
]


@pytest.fixture
def pg_dsn() -> str:
    """PostgreSQL DSN for real-service tests.

    Returns:
        The DSN from the environment or a compose default.
    """
    return os.getenv(
        "HELIX_TEST_PG_DSN",
        "postgresql+asyncpg://helix:helix@localhost:5432/helix",
    )


@pytest.fixture
def redis_url() -> str:
    """Redis URL for real-service tests.

    Returns:
        The URL from the environment or a compose default.
    """
    return os.getenv("HELIX_TEST_REDIS_URL", "redis://localhost:6379/0")


async def test_postgres_event_store_roundtrip(pg_dsn: str) -> None:
    """Append, conflict and reload against a real PostgreSQL."""
    try:
        from sqlalchemy.ext.asyncio import create_async_engine
    except ImportError:  # pragma: no cover
        pytest.skip("sqlalchemy not installed")
    from helix.domain.events import EventRegistry
    from helix.infrastructure.postgres import (
        PostgresEventStore,
        create_tables,
        session_factory,
    )
    from tests.conftest import MoneyDeposited

    engine = create_async_engine(pg_dsn)
    try:
        await create_tables(engine)
        registry = EventRegistry(MoneyDeposited)
        store = PostgresEventStore(engine, registry, session_factory(engine))
        import uuid

        stream_id = f"Wallet-itest-{uuid.uuid4()}"
        await store.append(
            stream_id,
            [MoneyDeposited(aggregate_id="itest", amount="10", version=1)],
            0,
        )
        envelopes = await store.load(stream_id)
        assert envelopes[0].event.amount == "10"
        from helix.domain.exceptions import ConcurrencyError

        with pytest.raises(ConcurrencyError):
            await store.append(
                stream_id,
                [MoneyDeposited(aggregate_id="itest", amount="1", version=2)],
                0,
            )
    finally:
        await engine.dispose()


async def test_redis_idempotency_roundtrip(redis_url: str) -> None:
    """The Redis idempotency store works against a real Redis."""
    try:
        from redis.asyncio import Redis
    except ImportError:  # pragma: no cover
        pytest.skip("redis not installed")
    from helix.infrastructure.redis import RedisIdempotencyStore

    client = Redis.from_url(redis_url, decode_responses=True)
    try:
        store = RedisIdempotencyStore(client, key_prefix="helix:test:")
        import uuid

        key = f"itest-{uuid.uuid4()}"
        assert await store.check_and_set(key, "hash-1") is True
        assert await store.check_and_set(key, "hash-1") is False
        await store.store_response(key, {"version": 5})
        assert await store.get_response(key) == {"version": 5}
    finally:
        await client.aclose()
