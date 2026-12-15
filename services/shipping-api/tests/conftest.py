"""Fixtures for shipping-api's tests: the rate cards the service ships, the
application over them, and spans kept in memory."""

import logging

import pytest
from fastapi.testclient import TestClient
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from shipping_api import rates
from shipping_api.app import create_app

_SPANS = InMemorySpanExporter()


@pytest.fixture(scope="session", autouse=True)
def fixture_tracer_provider():
    """Spans go to memory, so tests can read what they record."""
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(_SPANS))
    trace.set_tracer_provider(provider)


@pytest.fixture(name="spans")
def fixture_spans():
    """The spans finished during the test."""
    _SPANS.clear()
    return _SPANS


@pytest.fixture(scope="session", name="cards")
def fixture_cards():
    """The shipped rate cards, loaded as the service loads them."""
    return rates.load()


@pytest.fixture(name="new_client")
def fixture_new_client(cards):
    """Builds a client of a new application; stopping says whether its
    shutdown has begun."""

    def build(stopping: bool = False, **options) -> TestClient:
        app = create_app(cards, logging.getLogger("shipping-api"), lambda: stopping)
        return TestClient(app, **options)

    return build


@pytest.fixture(name="client")
def fixture_client(new_client):
    """A client of the service while it runs."""
    return new_client()
