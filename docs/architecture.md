# Architecture

Helix follows hexagonal (ports & adapters) design: the domain and
application layers define contracts; infrastructure provides adapters
(in-memory, PostgreSQL, Redis); the API layer is just another adapter.

```mermaid
flowchart TB
    subgraph API ["API layer (helix.api)"]
        R[REST routes]
        W[WebSocket feed]
    end
    subgraph APP ["Application layer (helix.application)"]
        CB[Command Bus]
        QB[Query Bus]
        TQ[Temporal Service]
        SO[Saga Orchestrator]
    end
    subgraph DOM ["Domain layer (helix.domain)"]
        AGG[Aggregates]
        EV[Events]
        CMD[Commands]
    end
    subgraph INFRA ["Infrastructure (helix.infrastructure)"]
        ES[Event Store<br/>InMemory / PostgreSQL]
        SS[Snapshot Store]
        PRJ[Projection Runner]
        RS[Redis]
    end

    R --> CB
    R --> QB
    R --> TQ
    W --> RS
    CB --> AGG
    AGG --> EV
    SO --> CB
    CB --> ES
    AGG --> SS
    ES --> PRJ
    PRJ --> QB
    ES --> SO
```

## The command flow

1. **Idempotency** — the bus hashes the command payload (excluding generated
   ids); a repeated key replays the stored response, a conflicting payload
   raises `IdempotencyConflictError` (409).
2. **Rehydration** — the handler's aggregate is rebuilt from its newest
   snapshot plus subsequent events.
3. **Business logic** — the handler raises events on the aggregate;
   `_apply_*` methods mutate state; invariants raise `DomainError`.
4. **Append** — events are appended with the expected version; violations
   surface as `ConcurrencyError` (409).
5. **Fan-out** — post-commit hooks notify the saga orchestrator, projection
   runner and WebSocket bridge, each of which advances independently.

## Consistency boundaries

- Aggregates are strongly consistent (transactional append per stream).
- Read models are eventually consistent with measurable lag.
- Sagas are eventually consistent with persisted state and compensation.
