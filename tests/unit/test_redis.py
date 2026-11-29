"""Unit tests for Redis infrastructure against an in-process fake client."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

from helix.domain.exceptions import IdempotencyConflictError
from helix.infrastructure.redis import (
    InMemoryIdempotencyStore,
    RedisEventPublisher,
    RedisIdempotencyStore,
    hash_payload,
)
from tests.conftest import MoneyDeposited


class FakeRedis:
    """Minimal in-process stand-in for redis.asyncio.Redis."""

    def __init__(self) -> None:
        """Create empty storage."""
        self.strings: dict[str, str] = {}
        self.streams: dict[str, list[tuple[str, dict[str, Any]]]] = {}
        self._stream_counter = 0

    async def get(self, key: str) -> str | None:
        """GET.

        Args:
            key: Redis key.

        Returns:
            Value or None.
        """
        return self.strings.get(key)

    async def set(
        self, key: str, value: str, nx: bool = False, ex: int | None = None
    ) -> bool | None:
        """SET with optional NX semantics.

        Args:
            key: Redis key.
            value: Value.
            nx: Only set when missing.
            ex: Expiry (ignored).

        Returns:
            True when set.
        """
        if nx and key in self.strings:
            return None
        self.strings[key] = value
        return True

    async def xadd(self, stream: str, fields: dict[str, Any]) -> str:
        """XADD.

        Args:
            stream: Stream key.
            fields: Message fields.

        Returns:
            The generated message id.
        """
        self._stream_counter += 1
        message_id = f"{self._stream_counter}-1"
        self.streams.setdefault(stream, []).append((message_id, dict(fields)))
        return message_id

    async def xread(
        self, streams: dict[str, str], block: int | None = None, count: int | None = None
    ) -> list[tuple[str, list[tuple[str, dict[str, Any]]]]]:
        """XREAD.

        Args:
            streams: Mapping of stream key to last seen id.
            block: Milliseconds to block (ignored).
            count: Max messages.

        Returns:
            Read results.
        """
        _ = block, count
        results = []
        for key, last_id in streams.items():
            messages = [
                (mid, fields)
                for mid, fields in self.streams.get(key, [])
                if int(mid.split("-")[0]) > int(last_id.split("-")[0])
            ]
            if messages:
                results.append((key, messages[: (count or 100)]))
        return results


def test_hash_payload_is_stable() -> None:
    """Payload hashing is canonical (order-independent) and unique."""
    assert hash_payload({"a": 1, "b": 2}) == hash_payload({"b": 2, "a": 1})
    assert hash_payload({"a": 1}) != hash_payload({"a": 2})


async def test_in_memory_idempotency_flow() -> None:
    """check_and_set reserves keys; conflicts raise; responses store."""
    store = InMemoryIdempotencyStore()
    assert await store.check_and_set("k1", "h1") is True
    assert await store.check_and_set("k1", "h1") is False
    with pytest.raises(IdempotencyConflictError):
        await store.check_and_set("k1", "h2")
    await store.store_response("k1", {"version": 3})
    assert await store.get_response("k1") == {"version": 3}
    assert await store.get_payload_hash("k1") == "h1"
    assert await store.get_response("missing") is None
    assert await store.get_payload_hash("missing") is None


async def test_in_memory_idempotency_expiry() -> None:
    """Expired reservations free the key."""
    store = InMemoryIdempotencyStore(ttl_seconds=-1)
    await store.check_and_set("k1", "h1", ttl_seconds=-1)
    assert await store.get_payload_hash("k1") is None
    assert await store.check_and_set("k1", "h2", ttl_seconds=60) is True


async def test_redis_idempotency_flow() -> None:
    """The Redis store mirrors the in-memory semantics."""
    store = RedisIdempotencyStore(FakeRedis())
    assert await store.check_and_set("k1", "h1") is True
    assert await store.check_and_set("k1", "h1") is False
    with pytest.raises(IdempotencyConflictError):
        await store.check_and_set("k1", "h2")
    await store.store_response("k1", {"ok": True})
    assert await store.get_response("k1") == {"ok": True}
    assert await store.get_payload_hash("k1") == "h1"
    assert await store.get_response("missing") is None


async def test_redis_event_publisher() -> None:
    """Publishing serialises events onto the Redis stream."""
    client = FakeRedis()
    registry = None
    from helix.domain.events import EventRegistry

    registry = EventRegistry(MoneyDeposited)
    publisher = RedisEventPublisher(client, registry)
    await publisher.publish("Wallet-W-1", MoneyDeposited(aggregate_id="W-1", amount="5"))
    messages = client.streams[RedisEventPublisher.STREAM_KEY]
    assert len(messages) == 1
    fields = messages[0][1]
    assert fields["type"] == "MoneyDeposited"
    assert json.loads(fields["data"])["amount"] == "5"


async def test_redis_event_subscribe() -> None:
    """Subscribe follows the stream and invokes the callback."""
    client = FakeRedis()
    from helix.domain.events import EventRegistry

    publisher = RedisEventPublisher(client, EventRegistry(MoneyDeposited))
    seen: list[str] = []
    done = asyncio.Event()

    async def callback(stream_id: str, event_type: str, doc: dict) -> None:
        """Record and stop.

        Args:
            stream_id: The stream.
            event_type: The event type.
            doc: The document.
        """
        seen.append((stream_id, event_type, doc["amount"]))
        done.set()

    stop = asyncio.Event()
    task = asyncio.create_task(publisher.subscribe(callback, block_ms=10, stop_event=stop))
    await asyncio.sleep(0.01)
    await publisher.publish("Wallet-W-1", MoneyDeposited(aggregate_id="W-1", amount="7"))
    await asyncio.wait_for(done.wait(), timeout=2)
    stop.set()
    await asyncio.wait_for(task, timeout=5)
    assert seen == [("Wallet-W-1", "MoneyDeposited", "7")]
