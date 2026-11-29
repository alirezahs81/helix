# Temporal queries

Temporal queries answer *what did this aggregate look like at time T?* by
replaying the event stream with an upper bound — deliberately ignoring
snapshots so the answer is exact regardless of snapshot cadence.

```python
temporal = TemporalQueryService(event_store, {"Account": Account})

# by stream version (inclusive)
state = await temporal.state_at("Account", "ACC-1", version=3)

# by timestamp (inclusive)
state = await temporal.state_at("Account", "ACC-1", as_of=datetime(2026, 1, 1, tzinfo=UTC))
```

Over HTTP:

```bash
curl 'localhost:8000/streams/Account/ACC-1/at?version=3'
curl 'localhost:8000/streams/Account/ACC-1/at?as_of=2026-01-01T12:00:00Z'
```

Response:

```json
{
  "aggregate_id": "ACC-1",
  "aggregate_type": "Account",
  "version": 4,
  "as_of_version": 3,
  "as_of_time": "2026-01-01T10:15:00Z",
  "state": {"owner": "Alice", "balance": "70", "status": "open"}
}
```

Related: `changes(aggregate_type, aggregate_id, from_version, until)` lists
the events that shaped the aggregate, and
`GET /streams/{type}/{id}/events` returns the full history.
