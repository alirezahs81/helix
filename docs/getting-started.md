# Getting started

## Requirements

- Python 3.12+
- [uv](https://docs.astral.sh/uv/) (package manager)
- Docker (for the full stack)

## Install

```bash
uv venv .venv
uv pip install -p .venv -e ".[dev,docs]"
```

## Build a domain

```python
from decimal import Decimal
from typing import ClassVar

from helix.domain.aggregates import AggregateRoot
from helix.domain.commands import Command
from helix.domain.events import DomainEvent


class WalletOpened(DomainEvent):
    aggregate_type: str = "Wallet"
    owner: str


class Wallet(AggregateRoot):
    aggregate_type: ClassVar[str] = "Wallet"

    def __init__(self, aggregate_id: str) -> None:
        super().__init__(aggregate_id)
        self.owner = ""

    def open(self, owner: str) -> None:
        self.raise_event(WalletOpened(aggregate_id=self.id, owner=owner))

    def _apply_wallet_opened(self, event: WalletOpened) -> None:
        self.owner = event.owner
```

## Wire and dispatch

```python
import asyncio
from helix.domain.events import EventRegistry
from helix.infrastructure.event_store import InMemoryEventStore
from helix.infrastructure.redis import InMemoryIdempotencyStore
from helix.application.command_handlers import CommandBus


class OpenWallet(Command):
    aggregate_type: ClassVar[str] = "Wallet"
    owner: str


async def main() -> None:
    registry = EventRegistry(WalletOpened)
    bus = CommandBus(InMemoryEventStore(registry), InMemoryIdempotencyStore(), registry)

    async def open_wallet(command: OpenWallet) -> list:
        wallet = Wallet(command.aggregate_id)
        wallet.open(command.owner)
        return wallet._pending_events

    bus.register_creation(OpenWallet, "Wallet", open_wallet)
    result = await bus.dispatch(OpenWallet(aggregate_id="W-1", owner="Alice"))
    print(result.to_response())


asyncio.run(main())
```

For the production setup (PostgreSQL + Redis + projections + sagas), see
`examples/bank_account/bank_account/app.py::build_bank_app` — it is the
reference wiring.
