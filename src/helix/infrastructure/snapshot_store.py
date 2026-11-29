"""Snapshot stores.

Snapshots let aggregates skip replaying thousands of events during
rehydration. The contract here is storage-agnostic; the Postgres
implementation lives in :mod:`helix.infrastructure.postgres`.
"""

from __future__ import annotations

from typing import Protocol

from helix.domain.aggregates import Snapshot
from helix.domain.exceptions import SnapshotStoreError


class SnapshotStore(Protocol):
    """Storage contract for aggregate snapshots."""

    async def save(self, snapshot: Snapshot) -> None:
        """Persist (or overwrite) the latest snapshot of an aggregate.

        Args:
            snapshot: Snapshot to store; keyed by aggregate type and id.
        """
        ...

    async def load(self, aggregate_type: str, aggregate_id: str) -> Snapshot | None:
        """Load the latest snapshot of an aggregate.

        Args:
            aggregate_type: Aggregate type name.
            aggregate_id: Aggregate identifier.

        Returns:
            The latest snapshot, or ``None`` when absent.
        """
        ...

    async def delete(self, aggregate_type: str, aggregate_id: str) -> bool:
        """Delete all snapshots of an aggregate.

        Args:
            aggregate_type: Aggregate type name.
            aggregate_id: Aggregate identifier.

        Returns:
            ``True`` if a snapshot existed and was deleted.
        """
        ...


class InMemorySnapshotStore:
    """In-memory :class:`SnapshotStore` for tests and development."""

    def __init__(self) -> None:
        """Create an empty store."""
        self._snapshots: dict[tuple[str, str], Snapshot] = {}

    async def save(self, snapshot: Snapshot) -> None:
        """Persist the snapshot, overwriting any previous one.

        Args:
            snapshot: Snapshot to store.

        Raises:
            SnapshotStoreError: If the snapshot is internally inconsistent.
        """
        if snapshot.aggregate_id == "" or snapshot.aggregate_type == "":
            raise SnapshotStoreError("Snapshot must identify its aggregate")
        key = (snapshot.aggregate_type, snapshot.aggregate_id)
        if key in self._snapshots and self._snapshots[key].version > snapshot.version:
            raise SnapshotStoreError(
                f"Refusing to overwrite snapshot at version "
                f"{self._snapshots[key].version} with older version {snapshot.version}"
            )
        self._snapshots[key] = snapshot

    async def load(self, aggregate_type: str, aggregate_id: str) -> Snapshot | None:
        """Load the latest snapshot.

        Args:
            aggregate_type: Aggregate type name.
            aggregate_id: Aggregate identifier.

        Returns:
            The snapshot or ``None``.
        """
        return self._snapshots.get((aggregate_type, aggregate_id))

    async def delete(self, aggregate_type: str, aggregate_id: str) -> bool:
        """Delete the snapshot if present.

        Args:
            aggregate_type: Aggregate type name.
            aggregate_id: Aggregate identifier.

        Returns:
            ``True`` when a snapshot was deleted.
        """
        return self._snapshots.pop((aggregate_type, aggregate_id), None) is not None
