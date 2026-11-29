# Bank Account example

A complete, runnable domain demonstrating every Helix feature on top of a
realistic business case.

## What it shows

| Feature | Where |
| --- | --- |
| Event-sourced aggregate with invariants | `bank_account/domain.py` (`Account`) |
| Process aggregate for sagas | `bank_account/saga.py` (`Transfer`) |
| Commands and creation/mutation handlers | `bank_account/app.py` |
| Checkpointed projection with rebuild | `bank_account/projections.py` (`account-summaries`) |
| Compensating saga | `bank_account/saga.py` (`TransferSaga`) |
| Temporal queries | `runner.py`, `GET /streams/Account/{id}/at` |
| Idempotency | `POST /commands` with `idempotency_key` |

## Run the demo (no services required)

```bash
make example
```

The runner opens two accounts, deposits and withdraws, executes a
successful transfer through the saga, executes a transfer that fails and
is **compensated** (refund + failed status), prints the projection read
model, and performs a temporal query.

## Run the API

```bash
python -c "
import asyncio
from bank_account.app import build_bank_app
from helix.config import Settings
import uvicorn

asyncio.run(_serve())  # see scripts/serve_example.py
"
```

or simply:

```bash
docker-compose up --build -d
```

## The transfer saga

```mermaid
stateDiagram-v2
    [*] --> Withdraw: TransferInitiated
    Withdraw --> Deposit: FundsWithdrawn
    Deposit --> Complete: FundsDeposited
    Complete --> [*]: TransferCompleted
    Withdraw --> Compensate: step failed
    Deposit --> Compensate: step failed
    Compensate --> [*]: refund + TransferFailed
```

If the withdrawal fails (e.g. insufficient funds), the saga refunds any
completed withdrawal and marks the transfer failed — the original command
completes successfully because a compensated transfer is a legitimate
business outcome.
