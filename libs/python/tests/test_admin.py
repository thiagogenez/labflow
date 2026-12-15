"""The admin port."""

import urllib.error
import urllib.request

import pytest

from labflow import admin


@pytest.mark.parametrize(
    "addr, want",
    [
        (":8080", ("", 8080)),
        ("127.0.0.1:9090", ("127.0.0.1", 9090)),
        ("shipping-api:80", ("shipping-api", 80)),
        (":0", ("", 0)),
        (":65535", ("", 65535)),
    ],
)
def test_split_addr(addr, want):
    """HTTP_ADDR is host:port or :port, as Go's net.Listen takes it."""
    assert admin.split_addr(addr) == want


@pytest.mark.parametrize(
    "addr",
    [
        "",
        "8080",
        "localhost",
        ":",
        ":http",
        ":65536",
        ":-1",
        ":+80",
        ": 80",
        "[::1]:8080",
        "[]:8080",
        "[127.0.0.1:9090",
        "::1:8080",
    ],
)
def test_split_addr_refuses_anything_else(addr):
    """No colon, a port that is no number up to 65535, or an IPv6 host is an
    error."""
    with pytest.raises(ValueError, match="must be host:port or :port"):
        admin.split_addr(addr)


def status(url: str) -> int:
    """The HTTP status a GET of url answers."""
    try:
        with urllib.request.urlopen(url, timeout=2) as response:
            return response.status
    except urllib.error.HTTPError as e:
        return e.code


def test_admin_server():
    """/healthz answers while the process runs, /readyz follows readiness, and
    the health check passes only when ready."""
    ready = {"value": False}
    server = admin.AdminServer("127.0.0.1:0", lambda: ready["value"])
    server.start()
    try:
        base = f"http://127.0.0.1:{server.port}"
        assert status(base + "/healthz") == 204
        assert status(base + "/readyz") == 503
        with pytest.raises(urllib.error.HTTPError):
            admin.probe(f":{server.port}")
        ready["value"] = True
        assert status(base + "/readyz") == 204
        admin.probe(f":{server.port}")
        assert status(base + "/metrics") == 200
        assert status(base + "/other") == 404
    finally:
        server.stop()
