# Bank Account Example

A complete working example of Helix: Event Sourcing + CQRS + Temporal
Queries + a compensating money-transfer Saga + projections + snapshots.

## Quick start

```bash
# from the repository root
make example          # end-to-end demo, no services required
make docker-up        # full API + PostgreSQL + Redis stack
```

Interactive API docs: <http://localhost:8000/docs>

## Try it over HTTP

```bash
BASE=http://localhost:8000

# open accounts
curl -X POST $BASE/accounts/ACC-1 -H 'Content-Type: application/json' -d '{"owner": "Alice"}'
curl -X POST $BASE/accounts/ACC-2 -H 'Content-Type: application/json' -d '{"owner": "Bob"}'

# deposit / withdraw
curl -X POST $BASE/accounts/ACC-1/deposit -d '{"amount": "100"}'
curl -X POST $BASE/accounts/ACC-2/withdraw -d '{"amount": "10"}'

# read model (projection-backed)
curl $BASE/accounts/ACC-1

# transfer via the saga
curl -X POST $BASE/accounts/transfers \
  -d '{"transfer_id": "TRF-1", "source": "ACC-1", "target": "ACC-2", "amount": "30"}'
curl $BASE/accounts/transfers/TRF-1     # -> {"state": {..., "status": "completed"}}

# temporal query: balance right after opening
curl "$BASE/streams/Account/ACC-1/at?version=1"

# event history
curl $BASE/streams/Account/ACC-1/events
```

## Domain rules

- Accounts must be opened with an owner (2+ chars) and non-negative
  initial balance / overdraft limit.
- Withdrawals cannot exceed balance + overdraft limit (422 problem
  details otherwise).
- Accounts close only at zero balance.

## Files

| File | Purpose |
| --- | --- |
| `bank_account/domain.py` | `Account` aggregate, events, commands |
| `bank_account/saga.py` | `Transfer` process aggregate + `TransferSaga` |
| `bank_account/projections.py` | `account-summaries` read model |
| `bank_account/app.py` | Wiring: buses, handlers, saga orchestrator, routes |
| `bank_account/runner.py` | The runnable end-to-end demo |
