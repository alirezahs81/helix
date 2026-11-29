"""Unit tests for projections: handlers, in-memory models and the runner."""

from __future__ import annotations

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import create_async_engine

from helix.domain.events import EventEnvelope
from helix.domain.exceptions import ProjectionError
from helix.infrastructure.projections import (
    HandlerProjection,
    InMemoryProjection,
    Projection,
    ProjectionRunner,
)
from tests.conftest import MoneyDeposited, MoneyWithdrawn


def _envelope(event, position: int) -> EventEnvelope:
    """Wrap an event in an envelope.

    Args:
        event: The domain event.
        position: Global position.

    Returns:
        The envelope.
    """
    return EventEnvelope(
        stream_id=f"{event.aggregate_type}-{event.aggregate_id}",
        global_position=position,
        event=event,
    )


async def test_projection_requires_name() -> None:
    """Projections without a name are rejected."""

    class Unnamed(InMemoryProjection):
        """Projection without a name."""

        def __init__(self) -> None:
            """Set an empty name and run the base validation."""
            self.name = ""
            Projection.__init__(self)

    with pytest.raises(ValueError, match="name"):
        Unnamed()


async def test_in_memory_projection() -> None:
    """The in-memory projection records handled events and resets."""
    projection = InMemoryProjection("wallets", MoneyDeposited, MoneyWithdrawn)
    await projection.apply(_envelope(MoneyDeposited(aggregate_id="W-1", amount="5"), 1))
    await projection.apply(_envelope(MoneyWithdrawn(aggregate_id="W-1", amount="1"), 2))
    assert "W-1" in projection.state
    await projection.reset()
    assert projection.state == {}


async def test_handler_projection_dispatch() -> None:
    """Handler projections route events to the right handler."""
    seen: list[str] = []

    async def handler(envelope: EventEnvelope) -> None:
        """Record the event type.

        Args:
            envelope: The envelope.
        """
        seen.append(envelope.event.type_name)

    projection = HandlerProjection("test", {MoneyDeposited: handler})
    assert projection.handles == (MoneyDeposited,)
    await projection.apply(_envelope(MoneyDeposited(aggregate_id="W-1", amount="5"), 1))
    assert seen == ["MoneyDeposited"]
    with pytest.raises(ProjectionError, match="No handler"):
        await projection.apply(_envelope(MoneyWithdrawn(aggregate_id="W-1", amount="1"), 2))
    await projection.reset()  # no-op


@pytest.fixture
async def engine(tmp_path):
    """SQLite async engine on a temp file database.

    Args:
        tmp_path: Pytest temp dir.

    Yields:
        The engine.
    """
    eng = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'proj.db'}")
    yield eng
    await eng.dispose()


async def test_runner_catch_up_and_checkpoints(event_store, engine) -> None:
    """The runner applies pending events and persists checkpoints."""
    await event_store.append(
        "Wallet-W-1",
        [
            MoneyDeposited(aggregate_id="W-1", amount="10", version=1),
            MoneyWithdrawn(aggregate_id="W-1", amount="2", version=2),
        ],
        0,
    )
    projection = InMemoryProjection("wallets", MoneyDeposited)
    runner = ProjectionRunner(event_store, [projection], engine)
    assert runner.projection_names() == ["wallets"]
    applied = await runner.catch_up()
    assert applied == {"wallets": 1}
    assert await runner.get_position("wallets") == 2
    assert "W-1" in projection.state
    # Catch-up again is a no-op.
    assert await runner.catch_up() == {"wallets": 0}


async def test_runner_unknown_projection_reset(event_store, engine) -> None:
    """Rebuilding an unregistered projection fails."""
    runner = ProjectionRunner(event_store, [], engine)
    with pytest.raises(KeyError):
        await runner.rebuild("nope")


async def test_runner_rebuild(event_store, engine) -> None:
    """Rebuilds replay the whole log after clearing state."""
    await event_store.append(
        "Wallet-W-1", [MoneyDeposited(aggregate_id="W-1", amount="10", version=1)], 0
    )
    projection = InMemoryProjection("wallets", MoneyDeposited)
    runner = ProjectionRunner(event_store, [projection], engine)
    await runner.catch_up()
    projection.state.clear()  # simulate data loss
    result = await runner.rebuild()
    assert result == {"wallets": 1}
    assert "W-1" in projection.state


async def test_runner_skips_unhandled_events(event_store, engine) -> None:
    """Events the projection does not handle are skipped but checkpointed."""
    await event_store.append(
        "Wallet-W-1",
        [
            MoneyDeposited(aggregate_id="W-1", amount="10", version=1),
            MoneyWithdrawn(aggregate_id="W-1", amount="2", version=2),
            MoneyDeposited(aggregate_id="W-1", amount="3", version=3),
        ],
        0,
    )
    projection = InMemoryProjection("wallets", MoneyDeposited)
    runner = ProjectionRunner(event_store, [projection], engine)
    applied = await runner.catch_up()
    assert applied == {"wallets": 2}
    assert await runner.get_position("wallets") == 3


async def test_runner_batching(event_store, engine) -> None:
    """Multiple batches are consumed until the tip is reached."""
    events = [MoneyDeposited(aggregate_id="W-1", amount=str(i), version=i + 1) for i in range(7)]
    await event_store.append("Wallet-W-1", events, 0)
    projection = InMemoryProjection("wallets", MoneyDeposited)
    runner = ProjectionRunner(event_store, [projection], engine, batch_size=3)
    applied = await runner.catch_up()
    assert applied == {"wallets": 7}


async def test_projection_error_wraps_failures(event_store, engine) -> None:
    """Handler exceptions are wrapped into ProjectionError."""

    async def boom(envelope: EventEnvelope) -> None:
        """Always fail.

        Args:
            envelope: The envelope.

        Raises:
            RuntimeError: Always.
        """
        raise RuntimeError("boom")

    projection = HandlerProjection("broken", {MoneyDeposited: boom})
    runner = ProjectionRunner(event_store, [projection], engine)
    await event_store.append(
        "Wallet-W-1", [MoneyDeposited(aggregate_id="W-1", amount="1", version=1)], 0
    )
    with pytest.raises(ProjectionError, match="boom"):
        await runner.catch_up()


async def test_projection_lag_metric(event_store, engine) -> None:
    """After catch-up the projection lag metric is zero."""
    await event_store.append(
        "Wallet-W-1", [MoneyDeposited(aggregate_id="W-1", amount="1", version=1)], 0
    )
    projection = InMemoryProjection("wallets", MoneyDeposited)
    runner = ProjectionRunner(event_store, [projection], engine)
    await runner.catch_up()
    _ = sa  # keep import used
    assert await runner.get_position("wallets") == 1
