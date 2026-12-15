"""shipping-api's commands: its configuration, with every problem reported
at startup, and the service as a process on a local port, with the health
check, JSON logs, and shutdown on SIGTERM as libs/go's httpserver does it."""

import json
import logging
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request

import pytest
from labflow.config import ConfigError, Env

from shipping_api import rates
from shipping_api.__main__ import Settings, main

QUOTE = "/v1/quotes?zone=DE&speed=standard&weight_grams=450"
TRACE_ID = "0af7651916cd43dd8448eb211c80319c"


def test_the_defaults_are_the_go_services():
    """Unset, the address and the shutdown times are libs/go's httpserver's."""
    settings = Settings.from_env(Env({}))
    assert (settings.host, settings.port) == ("", 8080)
    assert (settings.shutdown_delay, settings.shutdown_timeout) == (5, 20)
    assert settings.log_level == logging.INFO


def test_every_setting_is_read():
    """The address is split by labflow.admin, and a delay that is no whole
    number of seconds is rounded up, as uvicorn counts it in seconds."""
    environ = {
        "HTTP_ADDR": "127.0.0.1:9090",
        "SHUTDOWN_DELAY": "150ms",
        "SHUTDOWN_TIMEOUT": "1m",
        "LOG_LEVEL": "debug",
    }
    settings = Settings.from_env(Env(environ))
    assert (settings.host, settings.port) == ("127.0.0.1", 9090)
    assert (settings.shutdown_delay, settings.shutdown_timeout) == (1, 60)
    assert settings.log_level == logging.DEBUG


def test_port_0_is_refused():
    """The health check is another process: it cannot learn a port the
    system chose."""
    with pytest.raises(ConfigError, match="HTTP_ADDR must name a port other than 0"):
        Settings.from_env(Env({"HTTP_ADDR": ":0"}))


def test_every_problem_at_once():
    """One error names every problem."""
    environ = {
        "LOG_LEVEL": "loud",
        "HTTP_ADDR": "8080",
        "SHUTDOWN_DELAY": "soon",
        "SHUTDOWN_TIMEOUT": "0s",
    }
    with pytest.raises(ConfigError) as raised:
        Settings.from_env(Env(environ))
    for want in (
        "invalid log level",
        "HTTP_ADDR must be host:port or :port",
        "SHUTDOWN_DELAY must be",
        "SHUTDOWN_TIMEOUT must be",
    ):
        assert want in str(raised.value)


def test_serve_refuses_an_invalid_configuration(monkeypatch, capsys):
    """The service exits 1 before it listens, naming the problem."""
    monkeypatch.setenv("HTTP_ADDR", "localhost")
    assert main(["serve"]) == 1
    assert "HTTP_ADDR must be host:port or :port" in capsys.readouterr().err


def test_invalid_rate_cards_stop_the_service(monkeypatch, capsys):
    """The rate cards are validated at startup, not at the first quote."""

    def refuse(_cards):
        raise ValueError("currency must be EUR")

    monkeypatch.setattr(rates, "parse", refuse)
    assert main(["serve"]) == 1
    assert "rate cards: currency must be EUR" in capsys.readouterr().err


def test_an_unknown_command_is_refused(capsys):
    """Anything but serve and healthcheck is a usage error."""
    assert main(["quote"]) == 2
    assert "use serve or healthcheck" in capsys.readouterr().err


def status(url: str) -> int:
    """The HTTP status a GET of url answers, 0 when nothing listens."""
    request = urllib.request.Request(
        url, headers={"traceparent": f"00-{TRACE_ID}-b7ad6b7169203331-01"}
    )
    try:
        with urllib.request.urlopen(request, timeout=2) as response:
            return response.status
    except urllib.error.HTTPError as e:
        return e.code
    except OSError:
        return 0


def becomes(url: str, want: int, seconds: float) -> bool:
    """Whether url answers want within seconds."""
    deadline = time.monotonic() + seconds
    while status(url) != want:
        if time.monotonic() > deadline:
            return False
        time.sleep(0.02)
    return True


def serving(addr: str) -> subprocess.Popen:
    """Starts the service as a process on addr, exporting no spans."""
    environ = {
        "HTTP_ADDR": addr,
        "SHUTDOWN_DELAY": "3s",
        "SHUTDOWN_TIMEOUT": "5s",
        "OTEL_TRACES_EXPORTER": "none",
    }
    return subprocess.Popen(
        [sys.executable, "-m", "shipping_api", "serve"],
        env=os.environ | environ,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def test_sigterm_fails_readiness_keeps_serving_then_exits_0(monkeypatch):
    """On SIGTERM /readyz fails at once while quotes are still answered for
    SHUTDOWN_DELAY, on new connections; then the server stops and the
    process exits 0. Every line it wrote is JSON, uvicorn's included."""
    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        addr = f"127.0.0.1:{free.getsockname()[1]}"
    monkeypatch.setenv("HTTP_ADDR", addr)  # for the health check below
    with serving(addr) as service:
        try:
            assert becomes(f"http://{addr}/readyz", 204, 30), "never became ready"
            assert main(["healthcheck"]) == 0
            assert status(f"http://{addr}{QUOTE}") == 200

            service.send_signal(signal.SIGTERM)
            assert becomes(f"http://{addr}/readyz", 503, 1), "stayed ready"
            # uvicorn starts its shutdown within 0.1 seconds of the signal:
            # past that, only the delay keeps the port open.
            time.sleep(0.5)
            assert status(f"http://{addr}/readyz") == 503
            assert status(f"http://{addr}/healthz") == 204
            assert status(f"http://{addr}{QUOTE}") == 200
            assert service.wait(timeout=30) == 0
        finally:
            service.kill()
            stdout, stderr = service.communicate()
    assert main(["healthcheck"]) == 1
    assert stderr == ""
    records = [json.loads(line) for line in stdout.splitlines()]
    assert [r["msg"] for r in records] == [
        "http server starting",
        "request",
        "shutting down",
        "request",
        "http server stopped",
    ]
    assert all(r["service"] == "shipping-api" for r in records)
    assert records[1]["route"] == "/v1/quotes"
    assert records[1]["trace_id"] == TRACE_ID
    assert "weight_grams" not in stdout


def test_a_taken_port_exits_1():
    """A server that cannot listen says why, as JSON, and exits 1."""
    with socket.socket() as taken:
        taken.bind(("127.0.0.1", 0))
        taken.listen()
        with serving(f"127.0.0.1:{taken.getsockname()[1]}") as service:
            try:
                assert service.wait(timeout=30) == 1
            finally:
                service.kill()
                stdout, stderr = service.communicate()
    assert stderr == ""
    records = [json.loads(line) for line in stdout.splitlines()]
    assert [r["level"] for r in records[1:]] == ["ERROR", "ERROR"]
    assert "address already in use" in records[1]["msg"].lower()
    assert records[2]["msg"] == "http server could not start"
