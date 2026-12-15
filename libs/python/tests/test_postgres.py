"""The client-side deadline on database calls, against a real PostgreSQL, and
connection settings: the password only from its file, never from the URL,
and no option that could carry another credential."""

import socket
import threading
import time

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict

from labflow import postgres
from labflow.config import ConfigError, Env
from labflow.postgres import dsn_from_env


def test_a_call_to_a_frozen_server_fails_at_its_deadline(server, monkeypatch):
    """A server that stops answering after the connection opened cannot fire
    its own timeouts; the deadline fails the call instead of waiting
    forever."""
    monkeypatch.setattr(postgres, "CALL_DEADLINE_SECONDS", 2)
    conn = postgres.connect(server.new_database())
    outcome = []

    def call() -> None:
        try:
            with postgres.deadline(conn):
                conn.execute("SELECT 1")
        except psycopg.OperationalError as e:
            outcome.append(e)

    caller = threading.Thread(target=call, daemon=True)
    server.pause()
    try:
        caller.start()
        caller.join(8)
    finally:
        server.unpause()
        conn.close()
    assert not caller.is_alive(), "the call outlived its deadline"
    assert outcome, "the call did not fail"


def test_a_call_within_its_deadline_keeps_the_connection(server, monkeypatch):
    """A call that ends in time cancels the deadline, so the connection stays
    usable afterwards."""
    monkeypatch.setattr(postgres, "CALL_DEADLINE_SECONDS", 1)
    with postgres.connect(server.new_database()) as conn:
        with postgres.deadline(conn):
            conn.execute("SELECT 1")
        time.sleep(1.5)
        assert conn.execute("SELECT 1").fetchone() == (1,)


def test_a_stalled_name_lookup_fails_the_connection_at_its_deadline(monkeypatch):
    """psycopg resolves the host before its own connect timeout starts; a
    resolver that never answers fails the connection at the deadline."""
    monkeypatch.setattr(postgres, "CALL_DEADLINE_SECONDS", 1)
    resolved = threading.Event()

    def stalled(*_args, **_kwargs):
        resolved.wait(30)
        raise socket.gaierror("stalled")

    monkeypatch.setattr(socket, "getaddrinfo", stalled)
    start = time.monotonic()
    try:
        with pytest.raises(psycopg.OperationalError):
            postgres.connect("host=db.example user=x password=y dbname=z")
        assert time.monotonic() - start < 3, "the connection outlived its deadline"
        # While that attempt is stuck, another fails at once instead of
        # starting another thread behind it.
        start = time.monotonic()
        with pytest.raises(psycopg.OperationalError, match="has not ended"):
            postgres.connect("host=db.example user=x password=y dbname=z")
        assert time.monotonic() - start < 0.5, "a second attempt piled up"
    finally:
        resolved.set()


ONLY_OPTIONS = "may set only the query options"


@pytest.mark.parametrize(
    "url, want_error",
    [
        ("postgres://orders_app:0ldPass@postgres/orders", "must not carry a password"),
        ("postgres://orders_app@postgres/orders#0ldPass", "must not carry a password"),
        ("postgres://orders_app@postgres/orders?password=0ldPass", ONLY_OPTIONS),
        ("postgres://orders_app@postgres/orders?%70assword=0ldPass", ONLY_OPTIONS),
        ("postgres://orders_app@postgres/orders?%20password%20=0ldPass", ONLY_OPTIONS),
        ("postgres://orders_app@postgres/orders?password=", ONLY_OPTIONS),
        ("postgres://orders_app@postgres/orders?passfile=/tmp/pg", ONLY_OPTIONS),
        ("postgres://orders_app@postgres/orders?sslpassword=0ldPass", ONLY_OPTIONS),
        (
            "postgres://orders_app@postgres/orders?oauth_client_secret=0ldPass",
            ONLY_OPTIONS,
        ),
        ("postgres://orders_app@postgres/orders?sslmode", ONLY_OPTIONS),
        ("postgres://orders_app@postgres/orders?%20sslmode=disable", ONLY_OPTIONS),
        (
            "postgres://orders_app@postgres/orders?application_name=%ff",
            "is not a connection",
        ),
        ("postgres://postgres/orders", "must be a postgres:// URL"),
        ("postgres://orders_app@postgres:pg/orders", "must be a postgres:// URL"),
        ("postgres://orders_app@postgres:0/orders", "must be a postgres:// URL"),
        ("mysql://orders_app@db/orders", "must be a postgres:// URL"),
    ],
)
def test_dsn_refuses(secret_file, url, want_error):
    """A URL carrying a password or any option but a few non-secret ones, or
    no valid PostgreSQL URL, is refused, and the error repeats neither the
    URL's password nor the file's."""
    env = Env(
        {"DATABASE_URL": url, "DATABASE_PASSWORD_FILE": secret_file("p@ss/w0rd\n")}
    )
    assert dsn_from_env(env, "DATABASE_URL") == ""
    with pytest.raises(ConfigError, match="DATABASE_URL " + want_error) as raised:
        env.raise_errors()
    assert "0ldPass" not in str(raised.value) and "p@ss" not in str(raised.value)


def test_dsn_takes_the_password_from_its_file(secret_file):
    """The connection gets the file's password, whatever it contains, and the
    URL's non-secret options."""
    env = Env(
        {
            "DATABASE_URL": "postgres://orders_app@postgres:5432/orders?sslmode=disable",
            "DATABASE_PASSWORD_FILE": secret_file("p@ss/w0rd\n"),
        }
    )
    dsn = dsn_from_env(env, "DATABASE_URL")
    env.raise_errors()
    assert conninfo_to_dict(dsn) == {
        "user": "orders_app",
        "password": "p@ss/w0rd",
        "host": "postgres",
        "port": "5432",
        "dbname": "orders",
        "sslmode": "disable",
    }
