"""Unit tests for the saga framework with a fake redis-free setup."""

from __future__ import annotations

from typing import Any

import pytest

from helix.application.sagas import (
    InMemorySagaStore,
    Saga,
    SagaOrchestrator,
    SagaState,
    SagaStatus,
)
from helix.domain.events import EventEnvelope
from tests.conftest import MoneyDeposited, MoneyWithdrawn


class EchoSaga(Saga):
    """Test saga: starts on deposits, reacts to withdrawals."""

    saga_type = "EchoSaga"

    def __init__(self, *, fail_on: str | None = None) -> None:
        """Create the saga.

        Args:
            fail_on: Command name to simulate failure for.
        """
        super().__init__()
        self.fail_on = fail_on
        self.dispatched: list[str] = []
        self.compensated = False

    @property
    def starts_with(self) -> tuple[type, ...]:
        """Deposits start this saga."""
        return (MoneyDeposited,)

    @property
    def handles(self) -> tuple[type, ...]:
        """Withdrawals are handled while running."""
        return (MoneyWithdrawn,)

    def start(self, envelope: EventEnvelope, state: SagaState) -> list[Any]:
        """Record data and emit a sentinel command.

        Args:
            envelope: Triggering envelope.
            state: Fresh saga state.

        Returns:
            Commands to dispatch.
        """
        state.data["source"] = envelope.event.aggregate_id
        return [FakeCommand("StepOne", envelope.event.aggregate_id)]

    def handle(self, envelope: EventEnvelope, state: SagaState) -> list[Any]:
        """React to withdrawals.

        Args:
            envelope: The event envelope.
            state: Saga state.

        Returns:
            Commands to dispatch.
        """
        if state.data.get("done"):
            return []
        if envelope.event.aggregate_id != state.data.get("source"):
            return []
        state.data["done"] = True
        return [FakeCommand("StepTwo", envelope.event.aggregate_id)]

    def compensate(self, state: SagaState) -> list[Any]:
        """Produce a compensation command.

        Args:
            state: Saga state.

        Returns:
            Compensation commands.
        """
        self.compensated = True
        return [FakeCommand("Undo", state.saga_id)]

    def is_finished(self, state: SagaState) -> bool:
        """Finished after both steps.

        Args:
            state: Saga state.

        Returns:
            ``True`` when both steps ran.
        """
        return state.data.get("done", False) and "StepTwo" in state.completed_steps


class FakeCommand:
    """A stand-in command for orchestrator tests."""

    def __init__(self, name: str, aggregate_id: str) -> None:
        """Create the command.

        Args:
            name: Command name.
            aggregate_id: Target aggregate.
        """
        self.command_name = name
        self.aggregate_id = aggregate_id


def _envelope(event: Any, position: int = 1) -> EventEnvelope:
    """Wrap an event in an envelope.

    Args:
        event: The event.
        position: Global position.

    Returns:
        The envelope.
    """
    return EventEnvelope(
        stream_id=f"{event.aggregate_type}-{event.aggregate_id}",
        global_position=position,
        event=event,
    )


@pytest.fixture
def orchestrator() -> tuple[SagaOrchestrator, EchoSaga, InMemorySagaStore, list[FakeCommand]]:
    """An orchestrator with a fake dispatcher.

    Returns:
        Tuple of (orchestrator, saga, store, dispatched commands).
    """
    saga = EchoSaga()
    store = InMemorySagaStore()
    dispatched: list[FakeCommand] = []

    async def dispatch(command: FakeCommand) -> None:
        """Record the command.

        Args:
            command: The dispatched command.
        """
        if saga.fail_on and command.command_name == saga.fail_on:
            raise RuntimeError("boom")
        dispatched.append(command)

    return SagaOrchestrator([saga], store, dispatch), saga, store, dispatched


async def test_saga_starts_and_steps(
    orchestrator: tuple[SagaOrchestrator, EchoSaga, InMemorySagaStore, list[FakeCommand]],
) -> None:
    """Deposits start the saga; withdrawals drive the second step."""
    orch, saga, store, dispatched = orchestrator
    deposit = MoneyDeposited(aggregate_id="W-1", amount="10")
    await orch.on_event(_envelope(deposit, 1))
    assert [c.command_name for c in dispatched] == ["StepOne"]

    stored = await store.load("EchoSaga:W-1")
    assert stored is not None
    assert stored.status == SagaStatus.RUNNING
    assert stored.data["source"] == "W-1"

    withdrawal = MoneyWithdrawn(aggregate_id="W-1", amount="1")
    await orch.on_event(_envelope(withdrawal, 2))
    assert [c.command_name for c in dispatched] == ["StepOne", "StepTwo"]
    completed = await store.load("EchoSaga:W-1")
    assert completed.status == SagaStatus.COMPLETED


async def test_unrelated_aggregates_ignored(
    orchestrator: tuple[SagaOrchestrator, EchoSaga, InMemorySagaStore, list[FakeCommand]],
) -> None:
    """Events for other aggregates do not advance the saga."""
    orch, _saga, store, dispatched = orchestrator
    await orch.on_event(_envelope(MoneyDeposited(aggregate_id="W-1", amount="10")))
    _ = store
    await orch.on_event(_envelope(MoneyWithdrawn(aggregate_id="W-OTHER", amount="1"), 2))
    assert [c.command_name for c in dispatched] == ["StepOne"]


async def test_saga_start_is_idempotent(
    orchestrator: tuple[SagaOrchestrator, EchoSaga, InMemorySagaStore, list[FakeCommand]],
) -> None:
    """Duplicate triggering events do not restart the saga."""
    orch, _saga, _store, dispatched = orchestrator
    deposit = MoneyDeposited(aggregate_id="W-1", amount="10")
    envelope = _envelope(deposit)
    await orch.on_event(envelope)
    await orch.on_event(envelope)
    assert [c.command_name for c in dispatched] == ["StepOne"]


async def test_failure_triggers_compensation(
    orchestrator: tuple[SagaOrchestrator, EchoSaga, InMemorySagaStore, list[FakeCommand]],
) -> None:
    """A failing step runs compensation and marks the saga failed."""
    orch, saga, store, dispatched = orchestrator
    saga.fail_on = "StepOne"
    await orch.on_event(_envelope(MoneyDeposited(aggregate_id="W-1", amount="10")))
    assert saga.compensated is True
    stored = await store.load("EchoSaga:W-1")
    assert stored.status == SagaStatus.FAILED
    assert "Undo" in [c.command_name for c in dispatched]


async def test_saga_requires_type() -> None:
    """Sagas without a type name are rejected."""

    class NoType(Saga):
        """Saga without saga_type."""

        def start(self, envelope: EventEnvelope, state: SagaState) -> list[Any]:
            """Start.

            Args:
                envelope: The envelope.
                state: The state.

            Returns:
                Empty list.
            """
            return []

        def handle(self, envelope: EventEnvelope, state: SagaState) -> list[Any]:
            """Handle.

            Args:
                envelope: The envelope.
                state: The state.

            Returns:
                Empty list.
            """
            return []

        def compensate(self, state: SagaState) -> list[Any]:
            """Compensate.

            Args:
                state: The state.

            Returns:
                Empty list.
            """
            return []

    with pytest.raises(ValueError, match="saga_type"):
        NoType()


async def test_saga_state_serialisation() -> None:
    """Saga state roundtrips through serialisation."""
    state = SagaState("s1", "TestSaga")
    state.data["x"] = 1
    state.completed_steps.append("A")
    await InMemorySagaStore().save(state)
    doc = state.serialize()
    restored = SagaState.deserialize(doc)
    assert restored.saga_id == "s1"
    assert restored.data == {"x": 1}
    assert restored.completed_steps == ["A"]
    assert restored.version == state.version


async def test_in_memory_store_find_running_and_delete() -> None:
    """find_running only returns unfinished sagas; delete removes them."""
    store = InMemorySagaStore()
    running = SagaState("r1", "T")
    finished = SagaState("f1", "T", status=SagaStatus.COMPLETED)
    await store.save(running)
    await store.save(finished)
    assert [s.saga_id for s in await store.find_running("T")] == ["r1"]
    assert await store.delete("r1") is True
    assert await store.delete("r1") is False
    assert await store.load("r1") is None
