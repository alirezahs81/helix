"""Command bus with idempotent, traced and metric-instrumented dispatch.

The bus binds command types to handler functions. Two kinds of handlers
exist:

* **creation handlers** (``async (command) -> list[DomainEvent]``) for
  commands that give birth to a new aggregate;
* **mutation handlers** (``async (aggregate, command) -> None``) that receive
  the rehydrated aggregate and raise events on it; the bus drains and
  persists the aggregate's pending events.

Idempotency is enforced through an
:class:`~helix.infrastructure.redis.IdempotencyStore`: a retried command with
the same key and payload replays the stored response instead of executing
again; the same key with a different payload is a conflict.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any, TypeVar

from opentelemetry.trace import SpanKind

from helix.domain.aggregates import AggregateRoot
from helix.domain.commands import Command
from helix.domain.events import DomainEvent, EventEnvelope, EventRegistry
from helix.domain.exceptions import (
    AggregateNotFoundError,
    IdempotencyConflictError,
)
from helix.infrastructure.event_store import EventStore
from helix.infrastructure.redis import IdempotencyStore, hash_payload
from helix.observability.logging import bind_correlation, get_logger
from helix.observability.metrics import COMMAND_SECONDS, COMMANDS_TOTAL, EVENTS_APPENDED_TOTAL
from helix.observability.tracing import get_tracer

logger = get_logger(__name__)

TAggregate = TypeVar("TAggregate", bound=AggregateRoot)

MutationHandler = Callable[[AggregateRoot, Command], Awaitable[None]]
CreationHandler = Callable[[Command], Awaitable[list[DomainEvent]]]
EventHook = Callable[[EventEnvelope], Awaitable[None]]


@dataclass(slots=True)
class DispatchResult:
    """Outcome of a dispatched command.

    Attributes:
        aggregate_id: Identifier of the affected aggregate.
        aggregate_type: Aggregate type name.
        stream_version: Version of the stream after the command, or the
            current version when the command was idempotently replayed.
        events: Serialised events appended by this command (empty on replay).
        replayed: ``True`` when the response came from the idempotency store.
        correlation_id: Correlation id propagated from the command.
    """

    aggregate_id: str
    aggregate_type: str
    stream_version: int
    events: list[dict[str, Any]] = field(default_factory=list)
    replayed: bool = False
    correlation_id: str | None = None

    def to_response(self) -> dict[str, Any]:
        """Render the result as an API response payload.

        Returns:
            A JSON-serialisable dict.
        """
        return {
            "aggregate_id": self.aggregate_id,
            "aggregate_type": self.aggregate_type,
            "version": self.stream_version,
            "events": self.events,
            "replayed": self.replayed,
            "correlation_id": self.correlation_id,
        }

    @classmethod
    def from_response(cls, data: dict[str, Any]) -> DispatchResult:
        """Rebuild a result from a stored idempotency response.

        Args:
            data: The serialised response previously stored.

        Returns:
            The reconstructed result marked as replayed.
        """
        return cls(
            aggregate_id=data["aggregate_id"],
            aggregate_type=data["aggregate_type"],
            stream_version=data["version"],
            events=data.get("events", []),
            replayed=True,
            correlation_id=data.get("correlation_id"),
        )


class CommandBus:
    """Routes commands to registered handlers with idempotency and metrics."""

    def __init__(
        self,
        event_store: EventStore,
        idempotency_store: IdempotencyStore,
        registry: EventRegistry | None = None,
    ) -> None:
        """Create the command bus.

        Args:
            event_store: Event store used for aggregate rehydration.
            idempotency_store: Idempotency key storage.
            registry: Registry used to serialise appended events in results.
        """
        self._event_store = event_store
        self._idempotency = idempotency_store
        self._registry = registry or EventRegistry()
        self._mutation_handlers: dict[
            type[Command], tuple[MutationHandler, type[AggregateRoot]]
        ] = {}
        self._creation_handlers: dict[type[Command], tuple[CreationHandler, str]] = {}
        self._event_hooks: list[EventHook] = []

    # ------------------------------------------------------------------
    # Registration
    # ------------------------------------------------------------------

    def register(
        self,
        command_cls: type[Command],
        aggregate_cls: type[TAggregate],
        handler: MutationHandler,
    ) -> None:
        """Register a mutation handler for an existing-aggregate command.

        Args:
            command_cls: The command type handled.
            aggregate_cls: The aggregate class the command targets; used for
                rehydration and metrics.
            handler: ``async (aggregate, command) -> None`` performing the
                business logic by raising events on the aggregate.
        """
        self._mutation_handlers[command_cls] = (handler, aggregate_cls)

    def register_creation(
        self,
        command_cls: type[Command],
        aggregate_type: str,
        handler: CreationHandler,
    ) -> None:
        """Register a creation handler (aggregate birth).

        Args:
            command_cls: The command type handled.
            aggregate_type: Aggregate type created by the command.
            handler: ``async (command) -> list[DomainEvent]`` returning the
                birth events of the new aggregate.
        """
        self._creation_handlers[command_cls] = (handler, aggregate_type)

    def on_events(self, callback: EventHook) -> None:
        """Subscribe a post-commit callback invoked with every appended envelope.

        Used by the saga orchestrator and the WebSocket bridge to observe the
        event log in-process.

        Args:
            callback: Async callable receiving an
                :class:`~helix.domain.events.EventEnvelope`.
        """
        self._event_hooks.append(callback)

    # ------------------------------------------------------------------
    # Dispatch
    # ------------------------------------------------------------------

    async def dispatch(
        self, command: Command, *, idempotency_key: str | None = None
    ) -> DispatchResult:
        """Dispatch a command to its handler.

        Steps: idempotency check, tracing span, metrics, handler execution,
        event persistence and post-commit notification.

        Args:
            command: The command to dispatch.
            idempotency_key: Optional client-supplied idempotency key.

        Returns:
            A :class:`DispatchResult` describing what happened.

        Raises:
            IdempotencyConflictError: Same key, different payload.
            CommandRejectedError: Handler/aggregate rejected the command.
            ConcurrencyError: Concurrent stream modification.
            KeyError: No handler registered for the command type.
        """
        key = idempotency_key or str(command.command_id)
        payload_hash = hash_payload(
            command.model_dump(mode="json", exclude={"command_id", "correlation_id"})
        )

        stored_response = await self._idempotency.get_response(key)
        if stored_response is not None:
            stored_hash = await self._idempotency.get_payload_hash(key)
            if stored_hash is not None and stored_hash != payload_hash:
                raise IdempotencyConflictError(key)
            logger.info("command replayed", command=command.command_name, key=key)
            COMMANDS_TOTAL.labels(command=command.command_name, outcome="replayed").inc()
            return DispatchResult.from_response(stored_response)

        await self._idempotency.check_and_set(key, payload_hash)

        bind_correlation(str(command.correlation_id), str(command.command_id))
        command_name = command.command_name
        outcome = "ok"
        tracer = get_tracer()
        try:
            with tracer.start_as_current_span(
                f"command:{command_name}", kind=SpanKind.CLIENT
            ) as span:
                span.set_attribute("helix.command", command_name)
                span.set_attribute("helix.aggregate_id", command.aggregate_id)
                with COMMAND_SECONDS.labels(command=command_name).time():
                    result = await self._execute(command)
            result.correlation_id = str(command.correlation_id)
            await self._idempotency.store_response(key, result.to_response())
            return result
        except Exception as exc:
            outcome = self._outcome_for(exc)
            raise
        finally:
            COMMANDS_TOTAL.labels(command=command_name, outcome=outcome).inc()

    def _outcome_for(self, exc: Exception) -> str:
        """Map an exception to a metric outcome label.

        Args:
            exc: The exception raised during dispatch.

        Returns:
            One of ``concurrency``, ``rejected`` or ``error``.
        """
        if isinstance(exc, AggregateNotFoundError):
            return "rejected"
        from helix.domain.exceptions import ConcurrencyError, DomainError

        if isinstance(exc, ConcurrencyError):
            return "concurrency"
        if isinstance(exc, DomainError):
            return "rejected"
        return "error"

    async def _execute(self, command: Command) -> DispatchResult:
        """Resolve and run the handler, persisting produced events.

        Args:
            command: The command being executed.

        Returns:
            The dispatch result.

        Raises:
            KeyError: When no handler is registered for the command type.
        """
        mutation_entry = self._mutation_handlers.get(type(command))
        creation_entry = self._creation_handlers.get(type(command))
        if mutation_entry is None and creation_entry is None:
            msg = f"No handler registered for command {command.command_name}"
            raise KeyError(msg)

        if creation_entry is not None:
            creator, aggregate_type = creation_entry
            events = [
                e.model_copy(
                    update={
                        "correlation_id": command.correlation_id,
                        "causation_id": command.command_id,
                    }
                )
                for e in await creator(command)
            ]
            if not events:
                msg = f"Creation handler for {command.command_name} produced no events"
                raise ValueError(msg)
            new_version = await self._append(aggregate_type, events)
            return DispatchResult(
                aggregate_id=command.aggregate_id,
                aggregate_type=aggregate_type,
                stream_version=new_version,
                events=[self._serialize(e) for e in events],
            )

        assert mutation_entry is not None  # checked above
        handler, aggregate_cls = mutation_entry
        aggregate = await self._load_aggregate(command, aggregate_cls)
        await handler(aggregate, command)
        events = [
            e.model_copy(
                update={
                    "correlation_id": command.correlation_id,
                    "causation_id": command.command_id,
                }
            )
            for e in aggregate._pending_events
        ]
        aggregate._pending_events = []
        if not events:
            stream_id = self._stream_id(aggregate_cls.aggregate_type, command.aggregate_id)
            current = await self._event_store.current_version(stream_id)
            return DispatchResult(
                aggregate_id=command.aggregate_id,
                aggregate_type=aggregate_cls.aggregate_type,
                stream_version=current,
                replayed=False,
            )
        new_version = await self._append(aggregate_cls.aggregate_type, events)
        return DispatchResult(
            aggregate_id=command.aggregate_id,
            aggregate_type=aggregate_cls.aggregate_type,
            stream_version=new_version,
            events=[self._serialize(e) for e in events],
        )

    async def _load_aggregate(
        self, command: Command, aggregate_cls: type[TAggregate]
    ) -> TAggregate:
        """Rehydrate the aggregate a command targets by replaying its stream.

        Args:
            command: The command being dispatched.
            aggregate_cls: Concrete aggregate class to instantiate.

        Returns:
            The rehydrated aggregate.

        Raises:
            AggregateNotFoundError: If the stream has no events.
        """
        stream_id = self._stream_id(aggregate_cls.aggregate_type, command.aggregate_id)
        envelopes = await self._event_store.load(stream_id)
        if not envelopes:
            raise AggregateNotFoundError(aggregate_cls.aggregate_type, command.aggregate_id)
        aggregate = aggregate_cls.from_events(
            [envelope.event for envelope in envelopes], command.aggregate_id
        )
        aggregate.register_event_types(self._registry)
        return aggregate

    async def _append(self, aggregate_type: str, events: list[DomainEvent]) -> int:
        """Append produced events and run post-commit hooks.

        Args:
            aggregate_type: Aggregate type name.
            events: Events produced by the handler, in order.

        Returns:
            The new stream version.
        """
        stream_id = self._stream_id(aggregate_type, events[0].aggregate_id)
        expected_version = events[0].version - 1
        new_version = await self._event_store.append(stream_id, events, expected_version)
        envelopes = await self._event_store.load(stream_id, start_version=expected_version + 1)
        for envelope in envelopes:
            EVENTS_APPENDED_TOTAL.labels(
                event_type=envelope.event.type_name, aggregate_type=aggregate_type
            ).inc()
            for hook in self._event_hooks:
                await hook(envelope)
        return new_version

    def _serialize(self, event: DomainEvent) -> dict[str, Any]:
        """Serialise an event for API responses.

        Args:
            event: The domain event.

        Returns:
            JSON-serialised event document.
        """
        return self._registry.serialize(event)

    @staticmethod
    def _stream_id(aggregate_type: str, aggregate_id: str) -> str:
        """Build the stream id for an aggregate.

        Args:
            aggregate_type: Aggregate type name.
            aggregate_id: Aggregate identifier.

        Returns:
            ``<aggregate_type>-<aggregate_id>``.
        """
        return f"{aggregate_type}-{aggregate_id}"
