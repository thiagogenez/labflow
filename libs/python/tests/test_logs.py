"""JSON logs with the trace ID."""

import io
import json
import logging

import pytest
from opentelemetry.sdk.trace import TracerProvider

from labflow import logs


def test_logs_are_json_with_the_service_and_trace(monkeypatch):
    """A record is one JSON line with the service, its fields and the trace."""
    stream = io.StringIO()
    monkeypatch.setattr(logging.getLogger(), "handlers", [])
    log = logs.setup("test-service", logging.INFO, stream)
    tracer = TracerProvider().get_tracer("test")
    with tracer.start_as_current_span("work") as span:
        log.warning("held a message", extra={"event_id": "e1"})
    log.debug("hidden")
    lines = stream.getvalue().splitlines()
    assert len(lines) == 1
    entry = json.loads(lines[0])
    assert entry["level"] == "WARN"
    assert entry["msg"] == "held a message"
    assert entry["service"] == "test-service"
    assert entry["event_id"] == "e1"
    assert entry["trace_id"] == format(span.get_span_context().trace_id, "032x")
    assert entry["time"].endswith("Z")


@pytest.mark.parametrize(
    "name, want", [("debug", logging.DEBUG), ("WARN", logging.WARNING)]
)
def test_parse_level(name, want):
    """LOG_LEVEL takes Go's level names, in any case."""
    assert logs.parse_level(name) == want


def test_parse_level_refuses_unknown_levels():
    """An unknown level is a configuration error."""
    with pytest.raises(ValueError, match="invalid log level"):
        logs.parse_level("verbose")
