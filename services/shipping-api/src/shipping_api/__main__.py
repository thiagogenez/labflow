"""shipping-api: quotes shipping prices from rate cards, for order-api's
checkout (D55).

Usage: service [serve | healthcheck], or python -m shipping_api
"""

import logging
import math
import signal
import sys
from dataclasses import dataclass
from importlib.metadata import version

import uvicorn
from labflow import admin, logs, telemetry
from labflow.config import ConfigError, Env

from shipping_api import rates
from shipping_api.app import create_app

SERVICE = "shipping-api"


@dataclass(frozen=True)
class Settings:
    """Everything shipping-api reads from its environment, validated; the
    two shutdown times are in seconds. uvicorn counts the delay in whole
    seconds, so a fraction of one is rounded up."""

    log_level: int
    host: str
    port: int
    shutdown_delay: int
    shutdown_timeout: float

    @classmethod
    def from_env(cls, env: Env) -> Settings:
        """Reads every setting, raising ConfigError naming each problem."""
        level = logging.INFO
        try:
            level = logs.parse_level(env.string("LOG_LEVEL", "info"))
        except ValueError as e:
            env.check(False, str(e))
        host, port = "", 0
        try:
            host, port = admin.split_addr(env.string("HTTP_ADDR", ":8080"))
            # The health check is another process, which must know the port.
            env.check(port != 0, "HTTP_ADDR must name a port other than 0")
        except ValueError as e:
            env.check(False, f"HTTP_ADDR {e}")
        delay = math.ceil(env.duration("SHUTDOWN_DELAY", 5))
        timeout = env.duration("SHUTDOWN_TIMEOUT", 20)
        env.raise_errors()
        return cls(level, host, port, delay, timeout)


class _Server(uvicorn.Server):
    """uvicorn's server, which says when its shutdown begins."""

    async def shutdown(self, sockets=None) -> None:
        logging.getLogger(SERVICE).info(
            "shutting down",
            extra={"readiness_grace_seconds": self.config.timeout_lame_duck},
        )
        await super().shutdown(sockets)


def serve() -> int:
    """Serves quotes until SIGTERM or SIGINT, then shuts down as libs/go's
    httpserver does: not ready at once, still serving for SHUTDOWN_DELAY
    while load balancers stop routing here, then no new connections and up
    to SHUTDOWN_TIMEOUT for the requests in flight. uvicorn does all of it:
    the delay is its lame-duck period."""
    settings = Settings.from_env(Env())
    try:
        cards = rates.load()
    except ValueError as e:
        raise ConfigError(f"rate cards: {e}") from None
    log = logs.setup(SERVICE, settings.log_level)
    flush_traces = telemetry.setup(SERVICE, version(SERVICE))
    server = _Server(
        uvicorn.Config(
            # Not ready from the moment uvicorn's signal handler runs.
            create_app(cards, log, lambda: server.should_exit),
            host=settings.host,
            port=settings.port,
            # uvicorn's records go to labflow.logs' handler, warnings and
            # errors only: the service logs its own start, stop and requests.
            log_config=None,
            log_level=logging.WARNING,
            access_log=False,
            server_header=False,
            timeout_lame_duck=settings.shutdown_delay,
            timeout_graceful_shutdown=settings.shutdown_timeout,
        )
    )
    # uvicorn handles both signals while it serves, then restores the handlers
    # it found and raises the signal again: under Python's own, the process
    # would end with the signal's status. It finds its own handler instead,
    # which also keeps a signal that arrives before it serves.
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, server.handle_exit)
    log.info("http server starting", extra={"addr": f"{settings.host}:{settings.port}"})
    try:
        server.run()
    except SystemExit:
        # uvicorn has logged why: the port is taken, for one.
        log.error("http server could not start")
        return 1
    flush_traces()
    log.info("http server stopped")
    return 0


def main(args: list[str]) -> int:
    """Runs the command in args, returning the exit status."""
    command = args[0] if args else "serve"
    try:
        if command == "serve":
            return serve()
        if command == "healthcheck":
            # Ready, not merely alive, as the Go services' health check asks.
            admin.probe(Env().string("HTTP_ADDR", ":8080"))
            return 0
    except ConfigError as e:
        print(f"{SERVICE}: invalid configuration:\n{e}", file=sys.stderr)
        return 1
    except OSError as e:  # the health check could not reach the port
        print(f"{SERVICE}: {e}", file=sys.stderr)
        return 1
    print(
        f"{SERVICE}: unknown command {command!r}: use serve or healthcheck",
        file=sys.stderr,
    )
    return 2


def run() -> None:
    """The `service` command."""
    sys.exit(main(sys.argv[1:]))


if __name__ == "__main__":
    run()
