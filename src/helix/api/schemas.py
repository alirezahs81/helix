"""API request/response schemas and RFC 7807 problem details."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field


class ProblemDetails(BaseModel):
    """RFC 7807 ``application/problem+json`` document."""

    type: str = "about:blank"
    title: str
    status: int
    detail: str | None = None
    instance: str | None = None

    model_config = {"extra": "allow"}


class CommandEnvelope(BaseModel):
    """Generic command submission envelope for ``POST /commands``.

    Attributes:
        type: Registered command name (e.g. ``OpenAccount``).
        aggregate_id: Target aggregate identifier.
        payload: Command payload fields.
        idempotency_key: Optional client idempotency key.
        correlation_id: Optional correlation id for tracing.
    """

    type: str
    aggregate_id: str
    payload: dict[str, Any] = Field(default_factory=dict)
    idempotency_key: str | None = None
    correlation_id: str | None = None


class CommandAccepted(BaseModel):
    """Response to an accepted command."""

    aggregate_id: str
    aggregate_type: str
    version: int
    events: list[dict[str, Any]] = Field(default_factory=list)
    replayed: bool = False
    correlation_id: str | None = None


class EventDocument(BaseModel):
    """A serialised event as returned by history endpoints."""

    stream_id: str
    global_position: int
    version: int
    event: dict[str, Any]


class TemporalState(BaseModel):
    """Point-in-time reconstruction result."""

    aggregate_id: str
    aggregate_type: str
    version: int
    as_of_version: int
    as_of_time: str
    state: dict[str, Any]


class ProjectionStatus(BaseModel):
    """Projection catch-up status."""

    projection: str
    position: int
    behind: int


class HealthReport(BaseModel):
    """Health endpoint payload."""

    status: str
    version: str
    environment: str
