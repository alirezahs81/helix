# Sagas (process managers)

A saga coordinates a long-running business process that spans multiple
aggregates, persists its state between steps, and compensates (semantically
rolls back) completed work when a step fails.

## Anatomy

```python
class TransferSaga(Saga):
    saga_type = "TransferSaga"

    @property
    def starts_with(self): return (TransferInitiated,)

    @property
    def handles(self): return (Withdrawn, Deposited, TransferCompleted)

    def start(self, envelope, state) -> list[Command]:
        state.data["source"] = envelope.event.source
        return [WithdrawFunds(aggregate_id=envelope.event.source, ...)]

    def handle(self, envelope, state) -> list[Command]: ...

    def compensate(self, state) -> list[Command]:
        # refund a completed withdrawal, mark the transfer failed
        ...

    def is_finished(self, state) -> bool: ...
```

## Execution model

The `SagaOrchestrator` subscribes to the command bus's post-commit event
stream:

```mermaid
sequenceDiagram
    participant CB as Command Bus
    participant SO as Saga Orchestrator
    participant A as Source Account
    participant B as Target Account

    CB->>SO: TransferInitiated
    SO->>A: WithdrawFunds
    A-->>SO: FundsWithdrawn(transfer_id)
    SO->>B: DepositFunds
    B-->>SO: FundsDeposited(transfer_id)
    SO->>CB: CompleteTransfer
    CB->>SO: TransferCompleted (saga completes)
```

- State is persisted after every transition (`InMemorySagaStore` for tests,
  `SqlSagaStore` for PostgreSQL).
- A failing step triggers `compensate()`; the saga is marked `FAILED`
  instead of crashing the original command — a compensated transfer is a
  valid business outcome.
- Triggering events are idempotent: a repeated `TransferInitiated` does not
  restart an existing saga.

The full money-transfer saga with refund compensation lives in
`examples/bank_account/bank_account/saga.py`.
