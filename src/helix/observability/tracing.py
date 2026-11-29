"""Distributed tracing helpers built on OpenTelemetry.

The module provides a thin facade so application code can create spans
without depending directly on the (optional) tracer provider wiring.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from opentelemetry import trace
from opentelemetry.trace import Tracer

if TYPE_CHECKING:
    from opentelemetry.sdk.trace import TracerProvider


def configure_tracing(
    service_name: str = "helix",
    *,
    otlp_endpoint: str | None = None,
    sample_ratio: float = 1.0,
) -> TracerProvider:
    """Configure the global OpenTelemetry tracer provider.

    Without an ``otlp_endpoint`` spans are sampled in-memory only (no export),
    which keeps tests and local development dependency-free.

    Args:
        service_name: ``service.name`` resource attribute.
        otlp_endpoint: OTLP/HTTP endpoint to export spans to, if any.
        sample_ratio: Root span sampling probability in ``[0.0, 1.0]``.

    Returns:
        The configured SDK tracer provider.

    Raises:
        ImportError: If an OTLP endpoint is configured but exporter packages
            are not installed.
    """
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.sampling import ParentBasedTraceIdRatio

    provider = TracerProvider(
        resource=Resource.create({"service.name": service_name}),
        sampler=ParentBasedTraceIdRatio(max(min(sample_ratio, 1.0), 0.0)),
    )
    if otlp_endpoint:
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        from opentelemetry.sdk.trace.export import BatchSpanProcessor

        provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=otlp_endpoint)))
    trace.set_tracer_provider(provider)
    return provider


def get_tracer(instrumentation: str = "helix") -> Tracer:
    """Return a tracer for creating spans.

    Args:
        instrumentation: Instrumentation scope name.

    Returns:
        An OpenTelemetry tracer.
    """
    return trace.get_tracer(instrumentation)
