# Observability

Helix ships with the three observability pillars wired end-to-end.

## Structured logging

`configure_logging(level, format)` configures structlog; JSON in
production, pretty console in development. Correlation ids from commands
are bound via contextvars so every log line in a request carries
`correlation_id` and `causation_id`.

```python
from helix.observability.logging import configure_logging, get_logger

configure_logging("INFO", LogFormat.JSON)
log = get_logger("my.component")
log.info("processed", account_id="ACC-1")
```

## Metrics (Prometheus)

Exposed at `GET /metrics`:

| Metric | Meaning |
| --- | --- |
| `helix_commands_total{command,outcome}` | Dispatched commands (ok / replayed / rejected / concurrency / error) |
| `helix_command_seconds{command}` | Command latency histogram |
| `helix_events_appended_total{event_type,aggregate_type}` | Appended events |
| `helix_projection_lag_events{projection}` | Events a projection is behind |
| `helix_projection_seconds{projection}` | Per-event apply latency |
| `helix_projections_rebuilt_total{projection}` | Rebuild counter |
| `helix_saga_transitions_total{saga,outcome}` | Saga lifecycle transitions |
| `helix_snapshots_saved_total{aggregate_type}` | Snapshots written |
| `helix_concurrency_violations_total{aggregate_type}` | OCC conflicts |

## Tracing (OpenTelemetry)

`configure_tracing(service_name, otlp_endpoint, sample_ratio)` installs an
SDK tracer provider. Each command dispatch creates a span
(`command:<Name>`) with aggregate attributes; set
`HELIX_OTEL_ENABLED=true` and `HELIX_OTEL_ENDPOINT` to export via OTLP/HTTP.
