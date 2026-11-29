# Event Store

The event store is the single source of truth: an append-only,
stream-per-aggregate log with optimistic concurrency control.

## Contract

```python
class EventStore(Protocol):
    async def append(stream_id, events, expected_version) -> int: ...
    async def load(stream_id, start_version: int = 1) -> list[EventEnvelope]: ...
    async def load_until(stream_id, until: datetime) -> list[EventEnvelope]: ...
    async def load_all(from_position: int = 0, limit: int = 1000) -> list[EventEnvelope]: ...
    async def current_version(stream_id) -> int: ...
    async def global_position() -> int: ...
```

- `expected_version` is the version the writer believes the stream is at;
  a mismatch raises `ConcurrencyError` (HTTP 409 via the API).
- Every event gets a monotonically increasing `global_position` — the
  backbone for projection checkpoints and the Redis stream fan-out.
- `load_until` powers temporal (point-in-time) queries.

## Implementations

| Adapter | Module | Use |
| --- | --- | --- |
| `InMemoryEventStore` | `helix.infrastructure.event_store` | tests, dev |
| `PostgresEventStore` | `helix.infrastructure.postgres` | production |

The PostgreSQL implementation is written in SQLAlchemy Core and enforces
concurrency through a unique `(stream_id, version)` constraint, so it is
safe under concurrent writers. Schema creation is idempotent via
`create_tables(engine)`.

## Snapshots

Aggregates opt in by implementing `_snapshot_state()` / `_restore_state()`.
The repository writes a snapshot every `snapshot_interval` events
(configured via `HELIX_SNAPSHOT_INTERVAL`); rehydration combines the newest
snapshot with the tail of the stream. Temporal queries never use snapshots,
so point-in-time answers stay exact.
