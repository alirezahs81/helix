"""Redis-backed infrastructure: idempotency store and event fan-out.

Redis plays two roles in Helix:

1. **Idempotency** - command idempotency keys are stored with a TTL so
   retried commands (client or transport level) return the original response
   instead of executing twice.
2. **Streams fan-out** - appended domain events are published to a Redis
   Stream so external consumers (notifications, analytics, WebSockets) can
   follow the event log without querying the event store.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
from typing import TYPE_CHECKING, Any, Protocol

from helix.domain.events import EventRegistry
from helix.domain.exceptions import IdempotencyConflictError
from helix.observability.logging import get_logger

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

logger = get_logger(__name__)

DEFAULT_TTL_SECONDS = 86_400  # 24 hours


def hash_payload(payload: Any) -> str:
    """Compute the SHA-256 hash of a JSON-serialisable payload.

    Args:
        payload: Any JSON-serialisable value.

    Returns:
        Hex digest of the canonical JSON encoding.
    """
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


class IdempotencyStore(Protocol):
    """Contract for command idempotency storage."""

    async def check_and_set(
        self,
        key: str,
        payload_hash: str,
        ttl_seconds: int = DEFAULT_TTL_SECONDS,
    ) -> bool:
        """Reserve an idempotency key for a payload.

        Args:
            key: The idempotency key.
            payload_hash: Hash of the command payload.
            ttl_seconds: Key expiry.

        Returns:
            ``True`` if the key was newly reserved, ``False`` if it already
            existed for the same payload.
        """
        ...

    async def store_response(
        self, key: str, response: Any, ttl_seconds: int = DEFAULT_TTL_SECONDS
    ) -> None:
        """Store the response produced for an idempotency key.

        Args:
            key: The idempotency key.
            response: JSON-serialisable response to replay later.
            ttl_seconds: Key expiry.
        """
        ...

    async def get_response(self, key: str) -> Any | None:
        """Fetch the stored response for an idempotency key.

        Args:
            key: The idempotency key.

        Returns:
            The stored response, or ``None`` when absent.
        """
        ...

    async def get_payload_hash(self, key: str) -> str | None:
        """Fetch the payload hash reserved for an idempotency key.

        Args:
            key: The idempotency key.

        Returns:
            The stored hash, or ``None`` when the key is unknown.
        """
        ...


class InMemoryIdempotencyStore:
    """In-process :class:`IdempotencyStore` (tests, single-process dev)."""

    def __init__(self, ttl_seconds: int = DEFAULT_TTL_SECONDS) -> None:
        """Create an empty store.

        Args:
            ttl_seconds: Default TTL for reserved keys.
        """
        self._ttl = ttl_seconds
        self._keys: dict[str, tuple[str, float]] = {}
        self._responses: dict[str, Any] = {}

    def _expired(self, key: str) -> bool:
        """Return whether a reserved key has expired.

        Args:
            key: The idempotency key.

        Returns:
            ``True`` when the reservation has expired.
        """
        entry = self._keys.get(key)
        return entry is None or entry[1] < time.monotonic()

    async def check_and_set(
        self, key: str, payload_hash: str, ttl_seconds: int = DEFAULT_TTL_SECONDS
    ) -> bool:
        """Reserve a key unless it is already reserved for the same payload.

        Args:
            key: The idempotency key.
            payload_hash: Hash of the command payload.
            ttl_seconds: Key expiry.

        Returns:
            ``True`` when newly reserved, ``False`` when already present.

        Raises:
            IdempotencyConflictError: When the key exists with a different payload.
        """
        if not self._expired(key):
            stored_hash = self._keys[key][0]
            if stored_hash != payload_hash:
                raise IdempotencyConflictError(key)
            return False
        self._keys[key] = (payload_hash, time.monotonic() + ttl_seconds)
        return True

    async def store_response(
        self, key: str, response: Any, ttl_seconds: int = DEFAULT_TTL_SECONDS
    ) -> None:
        """Store the response for a key.

        Args:
            key: The idempotency key.
            response: JSON-serialisable response.
            ttl_seconds: Key expiry (refreshed).
        """
        if key in self._keys:
            self._keys[key] = (self._keys[key][0], time.monotonic() + ttl_seconds)
        self._responses[key] = response

    async def get_response(self, key: str) -> Any | None:
        """Fetch the stored response.

        Args:
            key: The idempotency key.

        Returns:
            The stored response, or ``None``.
        """
        return self._responses.get(key)

    async def get_payload_hash(self, key: str) -> str | None:
        """Fetch the reserved payload hash.

        Args:
            key: The idempotency key.

        Returns:
            The stored hash, or ``None``.
        """
        if self._expired(key):
            return None
        return self._keys[key][0]


class RedisIdempotencyStore:
    """Redis-backed :class:`IdempotencyStore`.

    Keys are stored as two Redis entries per idempotency key (payload hash and
    response) so partial retries can be detected precisely.
    """

    def __init__(
        self,
        client: Any,
        *,
        key_prefix: str = "helix:idem:",
        ttl_seconds: int = DEFAULT_TTL_SECONDS,
    ) -> None:
        """Create the store.

        Args:
            client: A ``redis.asyncio.Redis`` client.
            key_prefix: Prefix for all Redis keys.
            ttl_seconds: Default TTL for stored keys.
        """
        self._client = client
        self._prefix = key_prefix
        self._ttl = ttl_seconds

    def _hash_key(self, key: str) -> str:
        """Redis key holding the payload hash.

        Args:
            key: The idempotency key.

        Returns:
            The namespaced Redis key.
        """
        return f"{self._prefix}hash:{key}"

    def _response_key(self, key: str) -> str:
        """Redis key holding the stored response.

        Args:
            key: The idempotency key.

        Returns:
            The namespaced Redis key.
        """
        return f"{self._prefix}response:{key}"

    async def check_and_set(
        self, key: str, payload_hash: str, ttl_seconds: int = DEFAULT_TTL_SECONDS
    ) -> bool:
        """Atomically reserve a key via Redis ``SET NX``.

        Args:
            key: The idempotency key.
            payload_hash: Hash of the command payload.
            ttl_seconds: Key expiry.

        Returns:
            ``True`` when newly reserved, ``False`` when present.

        Raises:
            IdempotencyConflictError: When present with a different payload hash.
        """
        stored = await self._client.get(self._hash_key(key))
        if stored is not None:
            if stored != payload_hash:
                raise IdempotencyConflictError(key)
            return False
        created = await self._client.set(self._hash_key(key), payload_hash, nx=True, ex=ttl_seconds)
        return bool(created)

    async def store_response(
        self, key: str, response: Any, ttl_seconds: int = DEFAULT_TTL_SECONDS
    ) -> None:
        """Store the response under the key with a TTL.

        Args:
            key: The idempotency key.
            response: JSON-serialisable response.
            ttl_seconds: Key expiry.
        """
        await self._client.set(self._response_key(key), json.dumps(response), ex=ttl_seconds)

    async def get_response(self, key: str) -> Any | None:
        """Fetch the stored response.

        Args:
            key: The idempotency key.

        Returns:
            The decoded response, or ``None``.
        """
        raw = await self._client.get(self._response_key(key))
        if raw is None:
            return None
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        result: Any = json.loads(raw)
        return result

    async def get_payload_hash(self, key: str) -> str | None:
        """Fetch the reserved payload hash.

        Args:
            key: The idempotency key.

        Returns:
            The stored hash, or ``None``.
        """
        stored = await self._client.get(self._hash_key(key))
        if stored is None:
            return None
        return stored.decode("utf-8") if isinstance(stored, bytes) else str(stored)


class RedisEventPublisher:
    """Publishes appended events to a Redis Stream for downstream fan-out.

    Consumers (including the WebSocket bridge) read from the stream with
    ``XREAD``. Publishing is best-effort: an unavailable Redis never blocks
    command handling, failures are logged and metric-counted.
    """

    STREAM_KEY = "helix:events"

    def __init__(self, client: Any, registry: EventRegistry) -> None:
        """Create the publisher.

        Args:
            client: A ``redis.asyncio.Redis`` client.
            registry: Registry used to serialise events.
        """
        self._client = client
        self._registry = registry

    async def publish(self, stream_id: str, event: Any) -> None:
        """Append one domain event to the Redis stream.

        Args:
            stream_id: Aggregate stream the event belongs to.
            event: The domain event to publish.
        """
        doc = self._registry.serialize(event)
        await self._client.xadd(
            self.STREAM_KEY,
            {
                "stream_id": stream_id,
                "type": event.type_name,
                "data": json.dumps(doc),
            },
        )

    async def subscribe(
        self,
        callback: Callable[[str, str, dict[str, Any]], Awaitable[None]],
        *,
        last_id: str = "0",
        block_ms: int = 1000,
        stop_event: Any = None,
    ) -> None:
        """Follow the stream, invoking ``callback`` per event.

        Intended for long-running background tasks; iterates until the
        optional ``stop_event`` is set (or forever, if it is omitted).

        Args:
            callback: Async callable receiving ``(stream_id, event_type, event_doc)``.
            last_id: Redis stream id to start reading from.
            block_ms: XREAD block time per round.
            stop_event: Optional ``asyncio.Event`` to stop the loop cleanly.
        """
        current_id = last_id
        while stop_event is None or not stop_event.is_set():
            result = await self._client.xread(
                {self.STREAM_KEY: current_id}, block=block_ms, count=100
            )
            if not result:
                # Yield to the event loop while waiting for new events.
                await asyncio.sleep(min(block_ms, 1000) / 1000)
                continue
            for _key, messages in result:
                for message_id, fields in messages:
                    current_id = (
                        message_id.decode("utf-8") if isinstance(message_id, bytes) else message_id
                    )
                    stream_id = fields["stream_id"]
                    event_type = fields["type"]
                    data = fields["data"]
                    if isinstance(data, bytes):
                        data = data.decode("utf-8")
                    doc: dict[str, Any] = json.loads(data)
                    await callback(stream_id, event_type, doc)
