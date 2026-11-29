# API reference

The FastAPI layer is transport-only: all routes delegate to the command
bus, query services and projection runner.

## System

| Method | Path | Description |
| --- | --- | --- |
| GET | `/health` | Liveness payload (status, version, environment) |
| GET | `/metrics` | Prometheus exposition |
| WS | `/ws/events` | Live stream of every appended event as JSON |

## Commands

| Method | Path | Description |
| --- | --- | --- |
| POST | `/commands` | Generic dispatch by registered command name, supports `idempotency_key` |

Idempotent replay returns the stored response with `replayed: true`;
reusing a key with a different payload returns **409** problem details.

## Queries

| Method | Path | Description |
| --- | --- | --- |
| GET | `/streams/{type}/{id}/events` | Full event history |
| GET | `/streams/{type}/{id}/at?version=` or `?as_of=` | Temporal (point-in-time) state |

## Projections

| Method | Path | Description |
| --- | --- | --- |
| GET | `/projections/{name}/position` | Current checkpoint in the global log |
| POST | `/projections/{name}/rebuild` | Full rebuild from the event log |

## Errors — RFC 7807

Every error is an `application/problem+json` document:

```json
{
  "type": "https://helix.dev/errors/domain",
  "title": "Domain rule violated",
  "status": 422,
  "detail": "Insufficient funds: balance 35 would become -965",
  "stream_id": null,
  "aggregate_id": "ACC-2"
}
```

Common types: `domain` (422), `command-rejected` (422), `concurrency`
(409), `idempotency-conflict` (409), `aggregate-not-found` (404),
`unknown-command` (404), `validation` (422).
