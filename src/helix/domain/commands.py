"""Command abstractions.

Commands are immutable intents that target exactly one aggregate. The command
bus resolves a handler per command type, enforces idempotency and serialises
concurrent dispatch per stream.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import ClassVar

from pydantic import BaseModel, ConfigDict, Field


class Command(BaseModel):
    """Base class for all commands.

    Class attributes:
        aggregate_type: The aggregate type this command targets.

    Attributes:
        aggregate_id: Identifier of the targeted aggregate instance.
        command_id: Unique identifier for tracing and idempotency fallback.
        correlation_id: Links all commands/events caused by the same request.
    """

    model_config = ConfigDict(frozen=True)

    aggregate_type: ClassVar[str] = ""

    aggregate_id: str
    command_id: uuid.UUID = Field(default_factory=uuid.uuid4)
    correlation_id: uuid.UUID = Field(default_factory=uuid.uuid4)

    @property
    def command_name(self) -> str:
        """Canonical command name (``OpenAccount``)."""
        return type(self).__name__

    def causation_id(self) -> uuid.UUID:
        """The id used as ``causation_id`` for events this command produces."""
        return self.command_id

    def issued_at(self) -> datetime:
        """Timestamp used for tracing; commands are short-lived intents."""
        return datetime.now(UTC)


class Query(BaseModel):
    """Base class for all (read-side) queries."""

    model_config = ConfigDict(frozen=True)
