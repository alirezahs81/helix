# Projections

Projections (read models) consume the global event log asynchronously.

## Writing a projection

Subclass `Projection`, declare the event types you handle and apply them:

```python
class AccountSummaries(Projection):
    name = "account-summaries"

    @property
    def handles(self) -> Sequence[type[DomainEvent]]:
        return (AccountOpened, Deposited, Withdrawn, AccountClosed)

    async def apply(self, envelope: EventEnvelope) -> None:
        ...  # upsert your read model row

    async def reset(self) -> None:
        ...  # clear the read model before a rebuild
```

For dict-style read models there is `HandlerProjection` (mapping of event
class to async handler) and `InMemoryProjection` (tests and demos).

## Checkpoints and rebuilding

The `ProjectionRunner`:

- reads the global log in batches;
- skips events the projection does not handle (but still checkpoints past
  them);
- persists each projection's position in `helix_projection_checkpoints`,
  so restarts resume exactly where they stopped;
- exposes `rebuild(name)` — reset checkpoint to 0, clear the read model,
  replay everything. Also available as
  `POST /projections/{name}/rebuild`.
- exports `helix_projection_lag_events` to Prometheus.

## Querying

Read models are queried through the `QueryBus` or directly via your own
storage adapter; the bank example serves them at `GET /accounts/{id}`.
