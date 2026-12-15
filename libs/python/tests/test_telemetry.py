"""The flush of pending spans, which a silent collector cannot hold."""

import socket
import subprocess
import sys
import time

from opentelemetry import trace

from labflow import telemetry


def test_flush_gives_up_after_five_seconds(monkeypatch):
    """A collector that accepts spans but never answers cannot hold shutdown
    past five seconds."""
    with socket.socket() as collector:
        collector.bind(("127.0.0.1", 0))
        collector.listen()
        port = collector.getsockname()[1]
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", f"http://127.0.0.1:{port}")
        monkeypatch.delenv("OTEL_TRACES_EXPORTER", raising=False)
        flush = telemetry.setup("test-service", "1")
        with trace.get_tracer("test").start_as_current_span("work"):
            pass
        start = time.monotonic()
        flush()
        assert time.monotonic() - start < 6.5, "flush outlived its five seconds"


EXIT_PROBE = """
import socket, sys, time
from opentelemetry import trace
from labflow import telemetry
collector = socket.socket()
collector.bind(("127.0.0.1", 0))
collector.listen()
import os
os.environ["OTEL_EXPORTER_OTLP_ENDPOINT"] = f"http://127.0.0.1:{collector.getsockname()[1]}"
flush = telemetry.setup("exit-probe", "1")
with trace.get_tracer("t").start_as_current_span("work"):
    pass
flush()
"""


def test_exit_does_not_wait_on_the_exporter():
    """Once flush has given up, the process exits at once: the SDK's own exit
    hook would wait on the silent collector again."""
    start = time.monotonic()
    subprocess.run([sys.executable, "-c", EXIT_PROBE], check=True, timeout=60)
    assert time.monotonic() - start < 9, "exit waited on the exporter"
