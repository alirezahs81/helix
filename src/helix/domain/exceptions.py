"""Domain and framework exceptions.

Every exception carries the information required by the API layer to render
an RFC 7807 problem-details response without further mapping.
"""

from __future__ import annotations

from typing import Any


class HelixError(Exception):
    """Base class for all Helix errors.

    Attributes:
        title: Short, human-readable problem title.
        status: HTTP status code used when rendered as a problem detail.
        problem_type: URI identifying the problem type.
        extra: Additional problem-detail members.
    """

    title: str = "Internal error"
    status: int = 500
    problem_type: str = "https://helix.dev/errors/internal"
    extra: dict[str, Any] = {}

    def __init__(self, message: str | None = None, **extra: Any) -> None:
        """Create the error.

        Args:
            message: Human-readable detail; defaults to the class title.
            **extra: Additional RFC 7807 members (e.g. ``aggregate_id``).
        """
        self.message = message or self.title
        self.extra = {**self.extra, **extra}
        super().__init__(self.message)

    def to_problem_details(self) -> dict[str, Any]:
        """Render this error as RFC 7807 problem details.

        Returns:
            A dict suitable for ``application/problem+json`` responses.
        """
        details: dict[str, Any] = {
            "type": self.problem_type,
            "title": self.title,
            "status": self.status,
            "detail": self.message,
        }
        details.update({k: v for k, v in self.extra.items() if v is not None})
        return details


class DomainError(HelixError):
    """A business rule was violated."""

    title = "Domain rule violated"
    status = 422
    problem_type = "https://helix.dev/errors/domain"


class ConcurrencyError(HelixError):
    """Optimistic concurrency check failed while appending to a stream."""

    title = "Concurrent modification"
    status = 409
    problem_type = "https://helix.dev/errors/concurrency"

    def __init__(
        self,
        stream_id: str,
        expected_version: int,
        actual_version: int,
        message: str | None = None,
    ) -> None:
        """Create the error.

        Args:
            stream_id: Stream that was appended to.
            expected_version: Version the writer expected.
            actual_version: Version actually present in the store.
            message: Optional detail override.
        """
        super().__init__(
            message
            or (
                f"Stream {stream_id!r} expected version {expected_version} "
                f"but was at version {actual_version}"
            ),
            stream_id=stream_id,
            expected_version=expected_version,
            actual_version=actual_version,
        )


class StreamNotFoundError(HelixError):
    """The requested event stream does not exist."""

    title = "Stream not found"
    status = 404
    problem_type = "https://helix.dev/errors/stream-not-found"

    def __init__(self, stream_id: str, message: str | None = None) -> None:
        """Create the error.

        Args:
            stream_id: The missing stream.
            message: Optional detail override.
        """
        super().__init__(message or f"Stream {stream_id!r} not found", stream_id=stream_id)


class AggregateNotFoundError(HelixError):
    """The requested aggregate does not exist."""

    title = "Aggregate not found"
    status = 404
    problem_type = "https://helix.dev/errors/aggregate-not-found"

    def __init__(self, aggregate_type: str, aggregate_id: str, message: str | None = None) -> None:
        """Create the error.

        Args:
            aggregate_type: Aggregate type name.
            aggregate_id: Aggregate identifier.
            message: Optional detail override.
        """
        super().__init__(
            message or f"{aggregate_type} {aggregate_id!r} not found",
            aggregate_type=aggregate_type,
            aggregate_id=aggregate_id,
        )


class CommandRejectedError(DomainError):
    """A command was rejected by an aggregate or handler."""

    title = "Command rejected"
    status = 422
    problem_type = "https://helix.dev/errors/command-rejected"

    def __init__(self, command: str, reason: str) -> None:
        """Create the error.

        Args:
            command: Name of the rejected command.
            reason: Why the aggregate rejected it.
        """
        super().__init__(reason, command=command)


class IdempotencyConflictError(HelixError):
    """An idempotency key was reused with a different command payload."""

    title = "Idempotency key conflict"
    status = 409
    problem_type = "https://helix.dev/errors/idempotency-conflict"

    def __init__(self, key: str, message: str | None = None) -> None:
        """Create the error.

        Args:
            key: The conflicting idempotency key.
            message: Optional detail override.
        """
        super().__init__(
            message or f"Idempotency key {key!r} was already used with a different command",
            key=key,
        )


class SnapshotStoreError(HelixError):
    """A snapshot could not be stored or read."""

    title = "Snapshot store error"
    status = 500
    problem_type = "https://helix.dev/errors/snapshot-store"


class ProjectionError(HelixError):
    """A projection failed to apply an event."""

    title = "Projection error"
    status = 500
    problem_type = "https://helix.dev/errors/projection"

    def __init__(self, projection: str, message: str) -> None:
        """Create the error.

        Args:
            projection: Name of the failing projection.
            message: Failure detail.
        """
        super().__init__(message, projection=projection)


class SagaError(HelixError):
    """A saga failed to complete and could not (fully) compensate."""

    title = "Saga failure"
    status = 500
    problem_type = "https://helix.dev/errors/saga"
