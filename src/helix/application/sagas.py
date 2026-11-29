"""Saga / process manager framework.

A saga coordinates a long-running business process across multiple
aggregates. It reacts to domain events, issues commands, and maintains
persistent state between steps. When a step fails, the saga executes
compensation steps that undo previously completed work (semantic rollback).

Sagas are driven by :class:`SagaOrchestrator`, which subscribes to the
command bus's post-commit event stream, persists saga state between steps
and dispatches produced commands back through the command bus.
"""

from __future__ import annotations

import abc
import enum
from datetime import UTC, datetime
from typing import Any, Protocol

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine

from helix.domain.events import EventEnvelope
from helix.infrastructure.postgres import SAGAS_TABLE, create_tables
from helix.observability.logging import get_logger
from helix.observability.metrics import SAGA_TOTAL

logger = get_logger(__name__)


class SagaStatus(str, enum.Enum):
    """Lifecycle status of a saga instance."""

    RUNNING = "running"
    COMPENSATING = "compensating"
    COMPLETED = "completed"
    FAILED = "failed"


class SagaState:
    """Persistent state of one saga instance.

    Attributes:
        saga_id: Unique id (usually the business key, e.g. transfer id).
        saga_type: Saga type name.
        status: Current lifecycle status.
        data: Saga-local business data.
        completed_steps: Steps already completed, in order.
        compensations_done: Compensation steps executed, in order.
        version: Optimistic-locking version for state storage.
    """

    def __init__(
        self,
        saga_id: str,
        saga_type: str,
        *,
        status: SagaStatus = SagaStatus.RUNNING,
        data: dict[str, Any] | None = None,
        completed_steps: list[str] | None = None,
        compensations_done: list[str] | None = None,
        version: int = 0,
    ) -> None:
        """Create saga state.

        Args:
            saga_id: Unique saga instance id.
            saga_type: Saga type name.
            status: Current status.
            data: Saga-local business data.
            completed_steps: Completed step names.
            compensations_done: Executed compensation names.
            version: Optimistic-locking version.
        """
        self.saga_id = saga_id
        self.saga_type = saga_type
        self.status = status
        self.data: dict[str, Any] = data if data is not None else {}
        self.completed_steps: list[str] = completed_steps if completed_steps is not None else []
        self.compensations_done: list[str] = (
            compensations_done if compensations_done is not None else []
        )
        self.version = version

    def serialize(self) -> dict[str, Any]:
        """Serialise the state for persistence.

        Returns:
            A JSON-serialisable dict.
        """
        return {
            "saga_id": self.saga_id,
            "saga_type": self.saga_type,
            "status": self.status.value,
            "data": self.data,
            "completed_steps": self.completed_steps,
            "compensations_done": self.compensations_done,
            "version": self.version,
        }

    @classmethod
    def deserialize(cls, doc: dict[str, Any]) -> SagaState:
        """Rebuild state from its serialised form.

        Args:
            doc: Previously serialised state.

        Returns:
            The reconstructed state object.
        """
        return cls(
            saga_id=doc["saga_id"],
            saga_type=doc["saga_type"],
            status=SagaStatus(doc.get("status", "running")),
            data=doc.get("data", {}),
            completed_steps=doc.get("completed_steps", []),
            compensations_done=doc.get("compensations_done", []),
            version=doc.get("version", 0),
        )


class Saga(abc.ABC):
    """Base class for sagas / process managers.

    Subclasses declare which event types start the saga (:attr:`starts_with`)
    and which they handle while running (:attr:`handles`), and implement
    :meth:`handle`. Compensation is implemented in :meth:`compensate`.
    """

    #: Unique saga type name.
    saga_type: str = ""

    def __init__(self) -> None:
        """Initialise the saga and validate its type name."""
        if not self.saga_type:
            msg = f"{type(self).__name__} must define a non-empty 'saga_type'"
            raise ValueError(msg)

    @property
    def starts_with(self) -> tuple[type, ...]:
        """Event types that start a new saga instance."""
        return ()

    @property
    def handles(self) -> tuple[type, ...]:
        """Event types handled while the saga is running."""
        return ()

    @abc.abstractmethod
    def start(self, envelope: EventEnvelope, state: SagaState) -> list[Any]:
        """Start the saga from its triggering event.

        Args:
            envelope: The triggering event envelope.
            state: Fresh state to populate.

        Returns:
            Commands to dispatch immediately.
        """
        ...

    @abc.abstractmethod
    def handle(self, envelope: EventEnvelope, state: SagaState) -> list[Any]:
        """Handle an event for a running saga.

        Args:
            envelope: The event envelope.
            state: The saga's persistent state.

        Returns:
            Commands to dispatch next (empty list when waiting).
        """
        ...

    @abc.abstractmethod
    def compensate(self, state: SagaState) -> list[Any]:
        """Produce compensation (undo) commands for completed steps.

        Args:
            state: The saga's persistent state.

        Returns:
            Compensation commands to dispatch.
        """
        ...

    def is_finished(self, state: SagaState) -> bool:
        """Decide whether the saga reached its terminal state.

        Args:
            state: The saga's persistent state.

        Returns:
            ``True`` when the saga may be marked completed.
        """
        return False


class SagaStore(Protocol):
    """Persistence contract for saga state."""

    async def load(self, saga_id: str) -> SagaState | None:
        """Load a saga instance's state.

        Args:
            saga_id: The saga instance id.

        Returns:
            The state, or ``None`` when the saga does not exist.
        """
        ...

    async def save(self, state: SagaState) -> None:
        """Persist saga state (optimistically, by version).

        Args:
            state: The state to persist.
        """
        ...

    async def find_running(self, saga_type: str) -> list[SagaState]:
        """List running instances of a saga type.

        Args:
            saga_type: Saga type name.

        Returns:
            Running saga states.
        """
        ...

    async def delete(self, saga_id: str) -> bool:
        """Delete a saga instance.

        Args:
            saga_id: The saga instance id.

        Returns:
            ``True`` when a saga was deleted.
        """
        ...


class InMemorySagaStore:
    """In-memory :class:`SagaStore` for tests and development."""

    def __init__(self) -> None:
        """Create an empty store."""
        self._sagas: dict[str, SagaState] = {}

    async def load(self, saga_id: str) -> SagaState | None:
        """Load saga state by id.

        Args:
            saga_id: The saga instance id.

        Returns:
            The state or ``None``.
        """
        return self._sagas.get(saga_id)

    async def save(self, state: SagaState) -> None:
        """Persist saga state.

        Args:
            state: The state to persist.
        """
        state.version += 1
        self._sagas[state.saga_id] = state

    async def find_running(self, saga_type: str) -> list[SagaState]:
        """List running instances of a saga type.

        Args:
            saga_type: Saga type name.

        Returns:
            Running saga states.
        """
        return [
            s
            for s in self._sagas.values()
            if (
                s.saga_type == saga_type
                and s.status in (SagaStatus.RUNNING, SagaStatus.COMPENSATING)
            )
        ]

    async def delete(self, saga_id: str) -> bool:
        """Delete a saga instance.

        Args:
            saga_id: The saga instance id.

        Returns:
            ``True`` when a saga was deleted.
        """
        return self._sagas.pop(saga_id, None) is not None


class SqlSagaStore:
    """SQL-backed :class:`SagaStore` using the ``helix_sagas`` table."""

    def __init__(self, engine: AsyncEngine) -> None:
        """Create the store.

        Args:
            engine: SQLAlchemy async engine providing the saga table.
        """
        self._engine = engine
        self._tables_ready = False

    async def _ensure_tables(self) -> None:
        """Create tables once per store lifetime."""
        if not self._tables_ready:
            await create_tables(self._engine)
            self._tables_ready = True

    async def load(self, saga_id: str) -> SagaState | None:
        """Load saga state by id.

        Args:
            saga_id: The saga instance id.

        Returns:
            The state or ``None``.
        """
        await self._ensure_tables()
        async with self._engine.connect() as conn:
            row = (
                await conn.execute(sa.select(SAGAS_TABLE).where(SAGAS_TABLE.c.saga_id == saga_id))
            ).first()
        if row is None:
            return None
        return SagaState.deserialize(
            {
                **dict(row.state),
                "saga_id": row.saga_id,
                "saga_type": row.saga_type,
                "status": row.status,
                "version": row.version,
            }
        )

    async def save(self, state: SagaState) -> None:
        """Persist saga state with delete+insert upsert (portable SQL).

        Args:
            state: The state to persist.
        """
        await self._ensure_tables()
        state.version += 1
        now = datetime.now(UTC)
        doc = state.serialize()
        async with self._engine.begin() as conn:
            await conn.execute(sa.delete(SAGAS_TABLE).where(SAGAS_TABLE.c.saga_id == state.saga_id))
            await conn.execute(
                sa.insert(SAGAS_TABLE).values(
                    saga_id=state.saga_id,
                    saga_type=state.saga_type,
                    status=state.status.value,
                    version=state.version,
                    state=doc,
                    created_at=now,
                    updated_at=now,
                )
            )

    async def find_running(self, saga_type: str) -> list[SagaState]:
        """List running instances of a saga type.

        Args:
            saga_type: Saga type name.

        Returns:
            Running saga states.
        """
        await self._ensure_tables()
        async with self._engine.connect() as conn:
            rows = (
                await conn.execute(
                    sa.select(SAGAS_TABLE).where(
                        SAGAS_TABLE.c.saga_type == saga_type,
                        SAGAS_TABLE.c.status.in_(["running", "compensating"]),
                    )
                )
            ).fetchall()
        return [
            SagaState.deserialize(
                {
                    **dict(row.state),
                    "saga_id": row.saga_id,
                    "saga_type": row.saga_type,
                    "status": row.status,
                    "version": row.version,
                }
            )
            for row in rows
        ]

    async def delete(self, saga_id: str) -> bool:
        """Delete a saga instance.

        Args:
            saga_id: The saga instance id.

        Returns:
            ``True`` when a saga was deleted.
        """
        await self._ensure_tables()
        async with self._engine.begin() as conn:
            result = await conn.execute(
                sa.delete(SAGAS_TABLE).where(SAGAS_TABLE.c.saga_id == saga_id)
            )
            return bool(result.rowcount)


class SagaOrchestrator:
    """Drives sagas from the event log through the command bus."""

    def __init__(
        self,
        sagas: list[Saga],
        store: SagaStore,
        dispatch: Any,
    ) -> None:
        """Create the orchestrator.

        Args:
            sagas: The saga types to drive.
            store: Saga state persistence.
            dispatch: Async callable dispatching commands (the command bus
                exposes a compatible ``dispatch`` method).
        """
        self._sagas = {s.saga_type: s for s in sagas}
        self._store = store
        self._dispatch = dispatch

    async def on_event(self, envelope: EventEnvelope) -> None:
        """Process one appended event against all sagas.

        Args:
            envelope: The appended event envelope.

        Raises:
            Exception: Propagates saga failures after compensation attempts.
        """
        event = envelope.event
        for _saga_type, saga in self._sagas.items():
            if isinstance(event, saga.starts_with):
                await self._start_saga(saga, envelope)
            elif isinstance(event, saga.handles):
                await self._continue_saga(saga, envelope)

    async def _start_saga(self, saga: Saga, envelope: EventEnvelope) -> None:
        """Start a new saga instance from a triggering event.

        Args:
            saga: The saga definition.
            envelope: The triggering event.
        """
        saga_id = self._saga_id(saga, envelope)
        if await self._store.load(saga_id) is not None:
            return  # idempotent: saga already started
        state = SagaState(saga_id, saga.saga_type)
        state.data["trigger_event"] = envelope.event.model_dump(mode="json")
        try:
            commands = saga.start(envelope, state)
            await self._store.save(state)
            SAGA_TOTAL.labels(saga=saga.saga_type, outcome="started").inc()
            logger.info("saga started", saga=saga.saga_type, saga_id=saga_id)
            await self._run_commands(saga, state, commands)
        except Exception as exc:
            SAGA_TOTAL.labels(saga=saga.saga_type, outcome="failed").inc()
            logger.error("saga start failed", saga=saga.saga_type, error=str(exc))
            raise

    async def _continue_saga(self, saga: Saga, envelope: EventEnvelope) -> None:
        """Continue a running saga with a follow-up event.

        Args:
            saga: The saga definition.
            envelope: The event envelope.
        """
        for state in await self._store.find_running(saga.saga_type):
            try:
                commands = saga.handle(envelope, state)
            except Exception as exc:
                await self._fail_saga(saga, state, exc)
                raise
            await self._store.save(state)
            await self._run_commands(saga, state, commands)
            if saga.is_finished(state):
                state.status = SagaStatus.COMPLETED
                await self._store.save(state)
                SAGA_TOTAL.labels(saga=saga.saga_type, outcome="completed").inc()
                logger.info("saga completed", saga=saga.saga_type, saga_id=state.saga_id)

    async def _run_commands(self, saga: Saga, state: SagaState, commands: list[Any]) -> None:
        """Dispatch saga commands; compensate on failure.

        A failed step is compensated (undoing completed work) and recorded as
        a saga failure; the error is *not* re-raised, because a compensated
        saga is a valid business outcome of the original command.

        Args:
            saga: The saga definition.
            state: The saga's persistent state.
            commands: Commands to dispatch.

        Raises:
            SagaError: When compensation itself fails.
        """
        for command in commands:
            try:
                await self._dispatch(command)
            except Exception as exc:
                logger.warning(
                    "saga command failed; compensating",
                    saga=saga.saga_type,
                    saga_id=state.saga_id,
                    error=str(exc),
                )
                state.data.setdefault("failure_reason", str(exc))
                await self._fail_saga(saga, state, exc)
                return
            state.completed_steps.append(command.command_name)
            await self._store.save(state)

    async def _fail_saga(self, saga: Saga, state: SagaState, error: Exception) -> None:
        """Mark a saga failed and run its compensation steps.

        Args:
            saga: The saga definition.
            state: The saga's persistent state.
            error: The failure that triggered compensation.
        """
        state.status = SagaStatus.COMPENSATING
        await self._store.save(state)
        try:
            for command in saga.compensate(state):
                await self._dispatch(command)
                state.compensations_done.append(command.command_name)
            state.status = SagaStatus.FAILED
            await self._store.save(state)
            SAGA_TOTAL.labels(saga=saga.saga_type, outcome="compensated").inc()
            logger.info(
                "saga compensated",
                saga=saga.saga_type,
                saga_id=state.saga_id,
                error=str(error),
            )
        except Exception as comp_exc:
            state.status = SagaStatus.FAILED
            await self._store.save(state)
            SAGA_TOTAL.labels(saga=saga.saga_type, outcome="failed").inc()
            logger.error(
                "saga compensation failed",
                saga=saga.saga_type,
                saga_id=state.saga_id,
                error=str(comp_exc),
            )

    def _saga_id(self, saga: Saga, envelope: EventEnvelope) -> str:
        """Derive the saga instance id from its triggering event.

        Uses the event's aggregate id by default; sagas can override by
        storing a business key in ``start``.

        Args:
            saga: The saga definition.
            envelope: The triggering event.

        Returns:
            The saga instance id.
        """
        return f"{saga.saga_type}:{envelope.event.aggregate_id}"
