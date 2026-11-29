"""Prometheus metrics for the command, event and projection pipelines."""

from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest

#: Registry holding every Helix metric. A custom registry keeps the process
#: default registry clean (important for embedding Helix in existing apps).
REGISTRY = CollectorRegistry(auto_describe=True)

COMMANDS_TOTAL = Counter(
    "helix_commands_total",
    "Commands dispatched by name and outcome.",
    labelnames=["command", "outcome"],
    registry=REGISTRY,
)

COMMAND_SECONDS = Histogram(
    "helix_command_seconds",
    "Command handling latency in seconds.",
    labelnames=["command"],
    registry=REGISTRY,
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
)

EVENTS_APPENDED_TOTAL = Counter(
    "helix_events_appended_total",
    "Domain events appended to the event store.",
    labelnames=["event_type", "aggregate_type"],
    registry=REGISTRY,
)

PROJECTION_LAG = Gauge(
    "helix_projection_lag_events",
    "Number of global events a projection is behind the event store.",
    labelnames=["projection"],
    registry=REGISTRY,
)

PROJECTION_SECONDS = Histogram(
    "helix_projection_seconds",
    "Time a projection took to apply one event, in seconds.",
    labelnames=["projection"],
    registry=REGISTRY,
)

PROJECTIONS_REBUILT_TOTAL = Counter(
    "helix_projections_rebuilt_total",
    "Projection rebuilds triggered.",
    labelnames=["projection"],
    registry=REGISTRY,
)

SAGA_TOTAL = Counter(
    "helix_saga_transitions_total",
    "Saga state transitions by saga and outcome.",
    labelnames=["saga", "outcome"],
    registry=REGISTRY,
)

SNAPSHOT_SAVED_TOTAL = Counter(
    "helix_snapshots_saved_total",
    "Aggregate snapshots written.",
    labelnames=["aggregate_type"],
    registry=REGISTRY,
)

CONCURRENCY_VIOLATIONS_TOTAL = Counter(
    "helix_concurrency_violations_total",
    "Optimistic concurrency violations by aggregate type.",
    labelnames=["aggregate_type"],
    registry=REGISTRY,
)


def render_metrics() -> bytes:
    """Render all Helix metrics in Prometheus text exposition format.

    Returns:
        The exposition-format payload as bytes.
    """
    return generate_latest(REGISTRY)
