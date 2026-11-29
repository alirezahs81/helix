# Helix

[![CI](https://github.com/alirezahs81/helix/actions/workflows/ci.yml/badge.svg)](https://github.com/alirezahs81/helix/actions/workflows/ci.yml)
[![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)](https://www.python.org/downloads/)
[![Coverage](https://img.shields.io/badge/coverage-95%25-brightgreen.svg)](#testing)
[![Type checked: mypy strict](https://img.shields.io/badge/mypy-strict-blue.svg)](#commands)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

Helix is a production-grade, event-sourced CQRS platform in pure Python. It
gives you the hard parts of an event-driven system — the append-only event
store with optimistic concurrency, command/query separation, projections
with checkpoints and rebuilds, compensating sagas, snapshotting, temporal
(point-in-time) queries and full observability — as a reusable foundation.

## Highlights

- **Event Store** — append-only, stream-per-aggregate, `Expected Version`
  optimistic concurrency, PostgreSQL (asyncpg) or in-memory backend.
- **CQRS** — a command bus with idempotency keys and a query bus over read
  models.
- **Projections** — checkpointed catch-up from the global log, automatic
  full rebuilds, projection-lag metrics.
- **Temporal queries** — exact aggregate state at any version or timestamp.
- **Sagas / process managers** — long-running processes with persisted
  state and compensation (semantic rollback) on failure.
- **Snapshotting** — configurable interval; aggregates opt in.
- **Observability** — structlog JSON logging, OpenTelemetry tracing,
  Prometheus metrics for commands, events, projection lag and sagas.
- **API** — FastAPI REST + WebSocket event feed, RFC 7807 problem details.

## Architecture

```mermaid
flowchart LR
    C[Client] -->|commands| API[FastAPI API]
    C -->|queries| API
    C -->|subscribe| WS[WebSocket /ws/events]

    API --> CB[Command Bus]
    CB --> IDEM[Idempotency Store<br/>Redis]
    CB --> AGG[Aggregates<br/>domain logic]
    AGG --> ES[(Event Store<br/>PostgreSQL)]
    ES --> SNAP[(Snapshot Store)]

    ES -->|global log| PR[Projection Runner]
    PR --> RM[(Read Models)]
    PR --> CK[(Checkpoints)]

    ES -->|events| SG[Saga Orchestrator]
    SG -->|new commands| CB

    API --> QB[Query Bus] --> RM
    API --> TQ[Temporal Service] --> ES

    ES --> RS[Redis Stream fan-out] --> WS
```

The command path: a command enters the bus, is checked for idempotency
replay, dispatched to a handler that rehydrates the target aggregate
(snapshot + tail of events), raises domain events which are appended
atomically with an optimistic version check, then fanned out to sagas,
projections and WebSocket subscribers.

The query path never touches aggregates: read models are updated
asynchronously by the projection runner, and temporal queries replay the
event stream directly.

## Quick start

```bash
# install (Python 3.12+, uv)
uv venv .venv && uv pip install -p .venv -e ".[dev]"

# run the full stack
docker-compose up --build -d
# API docs: http://localhost:8000/docs  Metrics: http://localhost:8000/metrics

# or run everything in-process (no services needed)
make example
```

### A taste of the API

```bash
# open an account
curl -X POST localhost:8000/accounts/ACC-1 -H 'Content-Type: application/json' \
     -d '{"owner": "Alice"}'
# deposit
curl -X POST localhost:8000/accounts/ACC-1/deposit -d '{"amount": "100"}'
# read model (projection)
curl localhost:8000/accounts/ACC-1
# full event history
curl localhost:8000/streams/Account/ACC-1/events
# temporal query: state after version 1
curl 'localhost:8000/streams/Account/ACC-1/at?version=1'
# saga: transfer with automatic compensation on failure
curl -X POST localhost:8000/accounts/transfers \
     -d '{"transfer_id": "TRF-1", "source": "ACC-1", "target": "ACC-2", "amount": "30"}'
```

## Commands

| Command | Description |
| --- | --- |
| `make install` | Install the package with dev dependencies |
| `make test` | Run the full test suite |
| `make test-unit` / `make test-integration` | Run subsets |
| `make coverage` | Test suite with coverage report (min 90%) |
| `make lint` / `make typecheck` / `make format` | ruff / mypy strict / black |
| `make run` | Serve the API locally |
| `make docs` / `make build-docs` | MkDocs Material documentation |
| `make example` | Run the Bank Account demo end-to-end |
| `make docker-up` / `make docker-down` | Full stack via docker-compose |

## Testing

- **Unit** — aggregates, event store semantics, idempotency, saga
  orchestration, projections, observability (fast, no services).
- **Integration** — the SQL stores run against SQLite/aiosqlite (the same
  SQLAlchemy Core code paths as PostgreSQL in production) and the fully
  wired API is exercised through TestClient, including WebSocket.
- **Property-based** — Hypothesis proves replay-equals-incremental state,
  snapshot equivalence and serialisation roundtrips.

Real-service integration tests for PostgreSQL and Redis run automatically
when `docker-compose up` is available (see `tests/integration/`).

## Documentation

Full docs live in [`docs/`](docs/index.md) and build with
`make build-docs` (MkDocs Material, including Mermaid diagrams).

## The Bank Account example

[`examples/bank_account/`](examples/bank_account/bank_account/) is a
complete, runnable domain demonstrating every Helix feature: accounts with
overdraft rules, a live `account-summaries` projection, point-in-time
queries and a money-transfer saga that refunds the withdrawal when the
deposit leg fails. Run it with `make example`.

## License

MIT — see [LICENSE](LICENSE).
