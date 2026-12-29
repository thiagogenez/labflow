"""The handler end to end, with a real database and Mailpit: one email per
event, refusals, outages, age, and what reaches logs and traces (D64, D69);
and the hourly sweep's thread and the readiness it reports."""

import json
import logging
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any

import psycopg
import pytest
from labflow.rabbitmq import Delivery, Outage, Reject, Retry
from opentelemetry.trace import StatusCode
from prometheus_client import REGISTRY

from email_worker.handler import Handler, Sweeper
from email_worker.links import Links, token
from email_worker.mail import Mailer, MaybeSent, NotSent
from email_worker.store import Store

PAGE = "https://shop.example/orders/"
EMAILS_TOTAL = "email_worker_emails_total"
RESENDS_TOTAL = "email_worker_resend_attempts_total"


@pytest.fixture(name="event")
def fixture_event(example):
    """Builds an order.placed event of a given age with fresh IDs, or for a
    given order, with changes to its data: returns both IDs and the body."""

    def build(age=timedelta(seconds=1), order_id=None, data=None, **envelope_change):
        envelope = json.loads(json.dumps(example))
        event_id, order_id = str(uuid.uuid4()), order_id or str(uuid.uuid4())
        envelope |= {
            "id": event_id,
            "subject": order_id,
            "time": (datetime.now(UTC) - age).isoformat(),
        }
        envelope["data"]["order_id"] = order_id
        for path, value in (data or {}).items():
            *parents, key = path.split(".")
            target = envelope["data"]
            for parent in parents:
                target = target[int(parent) if isinstance(target, list) else parent]
            target[int(key) if isinstance(target, list) else key] = value
        envelope |= envelope_change
        return event_id, order_id, json.dumps(envelope).encode()

    return build


def count(name: str, **labels: str) -> float:
    """A counter's current value."""
    return REGISTRY.get_sample_value(name, labels) or 0.0


def sends(conninfo: str) -> list[tuple]:
    """Every send record's event ID, state, attempts and reply code."""
    with psycopg.connect(conninfo) as conn:
        return conn.execute(
            "SELECT event_id::text, state, attempts, reply_code FROM sends ORDER BY updated_at"
        ).fetchall()


def fails_once(store, method: str):
    """Makes the store's first call of method find the database down."""
    real, failed = getattr(store, method), []

    def flaky(*args):
        if not failed:
            failed.append(True)
            raise Outage("database: OperationalError")
        return real(*args)

    setattr(store, method, flaky)
    return store


@dataclass
class Counting:
    """A mailer that counts its sends, failing the first, or every one with
    always, as a lost reply would when maybe_sent is set."""

    mailer: Mailer
    maybe_sent: bool = False
    calls: int = 0
    always: bool = False

    def send(self, message) -> None:
        """Sends through the real mailer."""
        self.calls += 1
        self.mailer.send(message)
        if self.maybe_sent and (self.calls == 1 or self.always):
            raise MaybeSent("no answer to the email: TimeoutError")


@dataclass
class World:
    """What a handler test works with: a fresh database, the inbox, a counted
    mailer and an event builder."""

    store: Store
    mailer: Mailer
    mail: Counting
    inbox: Any
    conninfo: str
    event: Any
    token_key: bytes

    @property
    def links(self) -> Links:
        """Links to the test's order page."""
        return Links(PAGE, self.token_key)

    def handler(self, store: Store | None = None, mail: Any = None) -> Handler:
        """The handler, with the real store and the counted mailer unless
        given others."""
        return Handler(
            store or self.store, mail or self.mail, self.links, logging.getLogger("t")
        )

    def sends(self) -> list[tuple]:
        """Every send record's event ID, state, attempts and reply code."""
        return sends(self.conninfo)


@pytest.fixture(name="w")
def fixture_world(request):
    """The test's world, on a fresh database."""
    get = request.getfixturevalue
    mailer = get("mailer")
    return World(
        get("store"),
        mailer,
        Counting(mailer),
        get("inbox"),
        get("conninfo"),
        get("event"),
        get("token_key"),
    )


def test_sends_one_email_per_event(w):
    """The email arrives once with its link; a redelivery is skipped."""
    handler = w.handler()
    event_id, order_id, body = w.event()
    handler(Delivery(body))
    handler(Delivery(body))
    [received] = w.inbox.messages()
    assert received["MessageID"] == f"{event_id}@labflow.example"
    link = f"{PAGE}{order_id}#token={token(w.token_key, order_id)}"
    assert link in w.inbox.text(received)
    assert w.sends() == [(event_id, "sent", 1, None)]


def test_a_refused_email_is_settled_and_its_contact_gets_no_more(w):
    """A 5xx reply records the refusal and returns normally, so the message is
    acknowledged; a later event for the same order sends nothing."""
    handler = w.handler()
    w.inbox.chaos(recipient=550)
    refused = count(EMAILS_TOTAL, outcome="refused")
    undeliverable = count(EMAILS_TOTAL, outcome="undeliverable")
    event_id, order_id, body = w.event()
    handler(Delivery(body))
    assert w.sends() == [(event_id, "failed", 1, 550)]
    assert count(EMAILS_TOTAL, outcome="refused") == refused + 1
    w.inbox.chaos()
    handler(Delivery(w.event(order_id=order_id)[2]))
    assert count(EMAILS_TOTAL, outcome="undeliverable") == undeliverable + 1
    assert w.mail.calls == 1 and not w.inbox.messages()


def test_a_refusal_is_recorded_on_retry_without_a_second_send(w):
    """If the database fails while recording a refusal, the retry records it
    and does not ask the mail server again."""
    handler = w.handler(store=fails_once(w.store, "refused"))
    w.inbox.chaos(recipient=550)
    event_id, _, body = w.event()
    held = Delivery(body)
    with pytest.raises(Outage):
        handler(held)
    w.inbox.chaos()
    handler(held)
    assert w.mail.calls == 1 and not w.inbox.messages()
    assert w.sends() == [(event_id, "failed", 1, 550)]


def test_an_smtp_outage_holds_the_email_and_counts_no_resend(w):
    """While the mail server refuses the login, the handler raises an outage
    and gives its claim back; once it answers, the same delivery sends the
    email as a first attempt."""
    handler = w.handler()
    w.inbox.chaos(authentication=454)
    event_id, _, body = w.event()
    held = Delivery(body)
    with pytest.raises(NotSent):
        handler(held)
    assert not w.sends()
    w.inbox.chaos()
    resends = count(RESENDS_TOTAL)
    handler(held)
    assert w.sends() == [(event_id, "sent", 1, None)]
    assert count(RESENDS_TOTAL) == resends


def test_a_claim_not_given_back_is_given_back_first(w):
    """If the database fails while giving a claim back after an outage, the
    next attempt gives it back first, so the send is not counted as a
    resend."""
    handler = w.handler(store=fails_once(w.store, "release"))
    w.inbox.chaos(authentication=454)
    event_id, _, body = w.event()
    held = Delivery(body)
    with pytest.raises(NotSent):
        handler(held)
    assert [row[1] for row in w.sends()] == ["sending"]
    w.inbox.chaos()
    resends = count(RESENDS_TOTAL)
    handler(held)
    assert w.sends() == [(event_id, "sent", 1, None)]
    assert count(RESENDS_TOTAL) == resends


def test_a_possibly_sent_email_is_resent_only_after_its_claim_expires(w):
    """After a lost reply the claim stays, so a retry waits; once the claim
    expires, the retry takes it over and resends with the same Message-ID,
    counted."""
    handler = w.handler(mail=Counting(w.mailer, maybe_sent=True))
    event_id, _, body = w.event()
    held = Delivery(body)
    with pytest.raises(MaybeSent):
        handler(held)
    with pytest.raises(Retry):
        handler(held)
    with psycopg.connect(w.conninfo, autocommit=True) as conn:
        conn.execute("UPDATE sends SET claim_expires_at = now() - interval '1 second'")
    resends = count(RESENDS_TOTAL)
    handler(held)
    assert count(RESENDS_TOTAL) == resends + 1
    assert w.sends() == [(event_id, "sent", 2, None)]
    ids = [m["MessageID"] for m in w.inbox.messages()]
    assert ids == [f"{event_id}@labflow.example"] * 2


def test_an_accepted_email_is_recorded_on_retry_even_past_7_days(w):
    """If the database fails after the mail server accepted the email, the
    retry records it without sending again, even once the event has passed
    its 7 days."""
    handler = w.handler(store=fails_once(w.store, "sent"))
    event_id, _, body = w.event(age=timedelta(days=7) - timedelta(seconds=2))
    held = Delivery(body)
    with pytest.raises(Outage):
        handler(held)
    time.sleep(3)
    handler(held)
    assert w.mail.calls == 1 and len(w.inbox.messages()) == 1
    assert w.sends() == [(event_id, "sent", 1, None)]


def test_an_event_older_than_7_days_is_skipped(w):
    """Processing ends 7 days after the event's time (D64)."""
    before = count(EMAILS_TOTAL, outcome="expired")
    w.handler()(Delivery(w.event(age=timedelta(days=7, minutes=1))[2]))
    assert count(EMAILS_TOTAL, outcome="expired") == before + 1
    assert not w.inbox.messages() and not w.sends()


@pytest.mark.parametrize(
    "envelope, data",
    [
        ({"type": "labflow.order.shipped.v1"}, {}),
        ({"id": "not-a-uuid"}, {}),
        ({}, {"order_id": 12345}),
        ({}, {"customer.email": "ada@"}),
        ({}, {"customer.email": "ada@example.com\r\nBcc: eve@example.com"}),
        ({}, {"customer.first_name": "Ada\nBcc: eve@example.com"}),
        ({}, {"customer.first_name": None}),
        ({}, {"customer.first_name": ""}),
        ({}, {"lines": None}),
        ({}, {"lines": []}),
        ({}, {"lines": {}}),
        ({}, {"lines": ""}),
        ({}, {"lines.0.quantity": 100}),
        ({}, {"lines.0.name": None}),
        ({}, {"lines.0.quantity": True}),
        ({}, {"lines.0.quantity": 0}),
        ({}, {"lines.0.gross_amount": 89.5}),
        ({}, {"totals.gross_amount": "18140"}),
    ],
)
def test_an_event_without_what_its_email_needs_is_rejected(w, envelope, data):
    """A wrong type, an ID that is no UUID, or data the email cannot use goes
    to the dead-letter queue at once, before the database or the mail
    server."""
    with pytest.raises(Reject):
        w.handler()(Delivery(w.event(data=data, **envelope)[2]))
    assert w.mail.calls == 0 and not w.sends()


def test_errors_reach_logs_and_traces_without_their_messages(w, spans, caplog):
    """An unexpected error's message may repeat customer data, such as a
    database row; the span records only its type."""

    def broken(*_):
        raise RuntimeError("Failing row contains (ada@example.com, Ada)")

    w.store.save_contact = broken
    with caplog.at_level(logging.DEBUG), pytest.raises(RuntimeError):
        w.handler()(Delivery(w.event()[2]))
    [span] = spans.get_finished_spans()
    assert span.status.status_code == StatusCode.ERROR
    assert span.status.description == "RuntimeError"
    assert not span.events
    assert "ada@example.com" not in caplog.text


@pytest.mark.parametrize("stop_at", ["start", "save_contact", "undeliverable", "claim"])
def test_a_stopping_worker_returns_the_message_before_each_long_step(w, stop_at):
    """Once the worker is stopping, the message is returned, uncounted, before
    the next database call or the send, so the email in hand finishes within
    the grace period; a claim already taken is given back, so nothing counts
    as a resend."""
    _, _, body = w.event()
    delivery, calls = Delivery(body), []
    for name in ("save_contact", "undeliverable", "claim"):
        real = getattr(w.store, name)

        def call(*args, name=name, real=real):
            calls.append(name)
            result = real(*args)
            if name == stop_at:
                delivery.stopping.set()
            return result

        setattr(w.store, name, call)
    if stop_at == "start":
        delivery.stopping.set()
    with pytest.raises(Retry, match="stopping"):
        w.handler()(delivery)
    steps = ["save_contact", "undeliverable", "claim"]
    done = steps[: steps.index(stop_at) + 1] if stop_at != "start" else []
    assert calls == done, "a database call ran after the stop"
    assert w.mail.calls == 0 and not w.sends()


def test_a_refused_sender_does_not_mark_the_contact(w):
    """A refused sender or message is no fault of the address: the send is
    recorded as failed, but a later email for the order still goes out."""
    handler = w.handler()
    w.inbox.chaos(sender=550)
    event_id, order_id, body = w.event()
    handler(Delivery(body))
    assert w.sends() == [(event_id, "failed", 1, 550)]
    w.inbox.chaos()
    handler(Delivery(w.event(order_id=order_id)[2]))
    assert len(w.inbox.messages()) == 1, "a refused sender marked the contact"


def test_a_claim_owed_back_is_given_back_even_past_7_days(w):
    """A claim that could not be given back is given back on the next attempt
    even when the event has passed its 7 days meanwhile."""
    handler = w.handler(store=fails_once(w.store, "release"))
    w.inbox.chaos(authentication=454)
    _, _, body = w.event(age=timedelta(days=7) - timedelta(seconds=2))
    held = Delivery(body)
    with pytest.raises(NotSent):
        handler(held)
    w.inbox.chaos()
    time.sleep(3)
    handler(held)
    assert not w.sends() and not w.inbox.messages()


def test_a_resend_that_gets_no_answer_again_is_recorded_as_sent(w):
    """A server that accepts but answers too slowly would otherwise get the
    email again every 2 minutes; the takeover that again gets no answer is
    recorded as sent, so it gets two copies at most."""
    handler = w.handler(mail=Counting(w.mailer, maybe_sent=True))
    handler.mailer.always = True
    event_id, _, body = w.event()
    held = Delivery(body)
    with pytest.raises(MaybeSent):
        handler(held)
    with psycopg.connect(w.conninfo, autocommit=True) as conn:
        conn.execute("UPDATE sends SET claim_expires_at = now() - interval '1 second'")
    handler(Delivery(body))
    assert w.sends() == [(event_id, "sent", 2, None)], "the resend was not recorded"
    handler(Delivery(body))
    assert len(w.inbox.messages()) == 2


def wait_for(condition, timeout: float = 10) -> None:
    """Waits until condition() holds."""
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError("condition not met in time")
        time.sleep(0.05)


def test_a_sweep_runs_at_once_and_the_thread_stops_on_request(store):
    """The first sweep runs at start, makes the worker healthy, and stopping
    ends the hourly wait at once."""
    sweeper, stop = Sweeper(store, logging.getLogger("test")), threading.Event()
    thread = threading.Thread(target=sweeper.run, args=(stop,), daemon=True)
    assert not sweeper.healthy()
    thread.start()
    try:
        wait_for(sweeper.healthy)
    finally:
        stop.set()
        thread.join(2)
    assert not thread.is_alive()


def test_a_sweep_that_fails_later_reports_unhealthy(store, monkeypatch):
    """A database lost after a good sweep makes the worker not ready at the
    next sweep."""
    monkeypatch.setattr("email_worker.handler._SWEEP_EVERY", 0.1)
    monkeypatch.setattr("email_worker.handler._SWEEP_RETRY", 0.1)
    sweeper, stop = Sweeper(store, logging.getLogger("test")), threading.Event()
    thread = threading.Thread(target=sweeper.run, args=(stop,), daemon=True)
    thread.start()
    try:
        wait_for(sweeper.healthy)

        def down():
            raise Outage("database: OperationalError")

        monkeypatch.setattr(store, "sweep", down)
        wait_for(lambda: not sweeper.healthy())
    finally:
        stop.set()
        thread.join(2)


def test_an_unexpected_sweep_error_keeps_the_thread_and_reports_unhealthy(
    store, monkeypatch, caplog
):
    """An error that is no outage, such as a grant lost in a migration, is
    logged by type only and retried, with the worker not ready meanwhile:
    retention never stops silently."""
    monkeypatch.setattr("email_worker.handler._SWEEP_EVERY", 0.1)
    monkeypatch.setattr("email_worker.handler._SWEEP_RETRY", 0.1)
    sweeper, stop = Sweeper(store, logging.getLogger("test")), threading.Event()
    thread = threading.Thread(target=sweeper.run, args=(stop,), daemon=True)
    thread.start()
    try:
        wait_for(sweeper.healthy)

        def broken():
            raise RuntimeError("permission denied for table contacts (ada@example.com)")

        with caplog.at_level(logging.WARNING):
            monkeypatch.setattr(store, "sweep", broken)
            wait_for(lambda: not sweeper.healthy())
            time.sleep(0.3)
        assert thread.is_alive(), "the sweep thread died"
        records = [r for r in caplog.records if r.getMessage() == "the sweep failed"]
        assert records and records[0].error_type == "RuntimeError"
        assert "ada@example.com" not in caplog.text
    finally:
        stop.set()
        thread.join(2)


FAILED = (
    Path(__file__).resolve().parents[3]
    / "contracts/events/examples/labflow.order.payment_failed.v1.json"
)


REFUNDED = FAILED.with_name("labflow.order.late_charge_refunded.v1.json")


def example_event(
    example: Path, age=timedelta(seconds=1), **data
) -> tuple[str, str, datetime, bytes]:
    """An example event of a given age with fresh IDs and changes to its
    data: its ID, its order's, its time and the body."""
    envelope = json.loads(example.read_bytes())
    event_id, order_id = str(uuid.uuid4()), str(uuid.uuid4())
    at = datetime.now(UTC) - age
    envelope |= {"id": event_id, "subject": order_id, "time": at.isoformat()}
    envelope["data"] |= {"order_id": order_id} | data
    return event_id, order_id, at, json.dumps(envelope).encode()


failure_event = partial(example_event, FAILED)
refund_event = partial(example_event, REFUNDED)


def contacts(conninfo: str) -> list[tuple]:
    """Every stored contact, whole: order ID, email, first name, when it is
    deleted and when it was refused."""
    with psycopg.connect(conninfo) as conn:
        return conn.execute(
            "SELECT order_id::text, email, first_name, delete_after, undeliverable_at"
            " FROM contacts"
        ).fetchall()


def store_refused_contact(conninfo: str, order_id: str) -> None:
    """Stores Ada as the order's contact, refused for good."""
    with psycopg.connect(conninfo) as conn:
        conn.execute(
            "INSERT INTO contacts (order_id, email, first_name, delete_after, undeliverable_at)"
            " VALUES (%s, 'ada@example.com', 'Ada', now() + interval '60 days', now())",
            (order_id,),
        )


def test_payment_failed_email_goes_to_the_customer(w):
    """MAIL-01: one email to the event's customer, with the first name, the
    order's total and the link to the order page."""
    event_id, order_id, _, body = failure_event(
        customer={"email": "grace@example.com", "first_name": "Grace"}
    )
    w.handler()(Delivery(body))
    [received] = w.inbox.messages()
    assert [to["Address"] for to in received["To"]] == ["grace@example.com"]
    assert received["Subject"] == "Your LabFlow order was not placed"
    text = w.inbox.text(received)
    assert "Hello Grace," in text and "€181.40" in text
    assert f"{PAGE}{order_id}#token={token(w.token_key, order_id)}" in text
    assert w.sends() == [(event_id, "sent", 1, None)]


def test_payment_failed_redelivered_sends_no_second_email(w):
    """MAIL-06: the same event again is skipped as settled."""
    settled = count(EMAILS_TOTAL, outcome="settled")
    event_id, _, _, body = failure_event()
    handler = w.handler()
    handler(Delivery(body))
    handler(Delivery(body))
    assert w.mail.calls == 1 and len(w.inbox.messages()) == 1
    assert w.sends() == [(event_id, "sent", 1, None)]
    assert count(EMAILS_TOTAL, outcome="settled") == settled + 1


def test_payment_failed_stores_the_contact_for_60_days(w):
    """MAIL-07: the order's contact, kept until 60 days after the event."""
    _, order_id, at, body = failure_event(
        customer={"email": "grace@example.com", "first_name": "Grace"}
    )
    w.handler()(Delivery(body))
    with psycopg.connect(w.conninfo) as conn:
        contact = conn.execute(
            "SELECT email, first_name, delete_after FROM contacts WHERE order_id = %s",
            (order_id,),
        ).fetchone()
    assert contact == ("grace@example.com", "Grace", at + timedelta(days=60))


def test_payment_failed_skips_an_undeliverable_contact(w):
    """MAIL-08: no email to a contact the mail server refused for good."""
    undeliverable = count(EMAILS_TOTAL, outcome="undeliverable")
    _, order_id, _, body = failure_event()
    store_refused_contact(w.conninfo, order_id)
    w.handler()(Delivery(body))
    assert w.mail.calls == 0 and not w.inbox.messages() and not w.sends()
    assert count(EMAILS_TOTAL, outcome="undeliverable") == undeliverable + 1


def test_payment_failed_older_than_7_days_is_skipped(w):
    """MAIL-10: nothing is sent or stored for an event past 7 days, and it
    is counted as expired."""
    expired = count(EMAILS_TOTAL, outcome="expired")
    w.handler()(Delivery(failure_event(age=timedelta(days=7, minutes=1))[3]))
    assert count(EMAILS_TOTAL, outcome="expired") == expired + 1
    assert w.mail.calls == 0 and not w.inbox.messages() and not w.sends()


def test_late_charge_refunded_email_goes_to_the_customer(w):
    """LCE-03: one email to the event's customer, with the first name, the
    refunded amount and the link to the order page."""
    event_id, order_id, _, body = refund_event(
        customer={"email": "grace@example.com", "first_name": "Grace"}, amount=4250
    )
    # Another contact stored for the order is not who the email goes to.
    w.store.save_contact(order_id, "ada@example.com", "Ada", datetime.now(UTC))
    w.handler()(Delivery(body))
    [received] = w.inbox.messages()
    assert [to["Address"] for to in received["To"]] == ["grace@example.com"]
    text = w.inbox.text(received)
    assert "Hello Grace," in text and "€42.50" in text
    assert f"{PAGE}{order_id}#token={token(w.token_key, order_id)}" in text
    assert w.mail.calls == 1 and w.sends() == [(event_id, "sent", 1, None)]


def test_late_charge_refunded_redelivered_sends_no_second_email(w):
    """LCE-06: the same event again is skipped as settled."""
    settled = count(EMAILS_TOTAL, outcome="settled")
    event_id, _, _, body = refund_event()
    handler = w.handler()
    handler(Delivery(body))
    handler(Delivery(body))
    assert w.mail.calls == 1 and len(w.inbox.messages()) == 1
    assert w.sends() == [(event_id, "sent", 1, None)]
    assert count(EMAILS_TOTAL, outcome="settled") == settled + 1


def test_late_charge_refunded_skips_an_undeliverable_contact(w):
    """LCE-07: no email to a contact the mail server refused for good."""
    undeliverable = count(EMAILS_TOTAL, outcome="undeliverable")
    _, order_id, _, body = refund_event()
    store_refused_contact(w.conninfo, order_id)
    w.handler()(Delivery(body))
    assert w.mail.calls == 0 and not w.inbox.messages() and not w.sends()
    assert count(EMAILS_TOTAL, outcome="undeliverable") == undeliverable + 1


def test_late_charge_refunded_older_than_7_days_is_skipped(w):
    """LCE-08: nothing is sent or stored for an event past 7 days, and it
    is counted as expired."""
    expired = count(EMAILS_TOTAL, outcome="expired")
    w.handler()(Delivery(refund_event(age=timedelta(days=7, minutes=1))[3]))
    assert count(EMAILS_TOTAL, outcome="expired") == expired + 1
    assert w.mail.calls == 0 and not w.inbox.messages() and not w.sends()
    assert not contacts(w.conninfo)


@pytest.mark.parametrize(
    "envelope, data",
    [
        ({"id": "not-a-uuid"}, {}),
        # What Python's UUID parser accepts beyond the canonical spelling.
        ({"id": "0xa2885e9c1f7d3ab4c26f0e1d2c3b4c"}, {}),
        ({"id": "01_a2885e9c1f7d3ab4c26f0e1d2c3b4"}, {}),
        ({"id": "urn:uuid:01a2885e-9c1f-7d3a-b4c2-6f0e1d2c3b4c"}, {}),
        ({"id": "01A2885E-9C1F-7D3A-B4C2-6F0E1D2C3B4C"}, {}),
        ({}, {"order_id": 12345}),
        ({}, {"order_id": "not-a-uuid"}),
        ({}, {"order_id": "0xa2885e9c1f7d3ab4c26f0e1d2c3b4c"}),
        ({}, {"order_id": "urn:uuid:01a2885e-9c1f-7d3a-b4c2-6f0e1d2c3b4c"}),
        ({}, {"order_id": "{01a2885e-9c1f-7d3a-b4c2-6f0e1d2c3b4c}"}),
        ({}, {"order_id": "01a2885e9c1f7d3ab4c26f0e1d2c3b4c"}),
        ({}, {"customer": {"first_name": "Ada"}}),
        ({}, {"customer": {"email": "ada@", "first_name": "Ada"}}),
        (
            {},
            {
                "customer": {
                    "email": "ada@example.com\r\nBcc: eve@example.com",
                    "first_name": "Ada",
                }
            },
        ),
        ({}, {"customer": {"email": "ada@example.com"}}),
        ({}, {"customer": {"email": "ada@example.com", "first_name": ""}}),
        (
            {},
            {
                "customer": {
                    "email": "ada@example.com",
                    "first_name": "Ada\nBcc: eve@example.com",
                }
            },
        ),
        ({}, {"amount": None}),
        ({}, {"amount": "18140"}),
        ({}, {"amount": 181.4}),
        ({}, {"amount": True}),
        ({}, {"amount": -1}),
        ({}, {"amount": 0}),
        ({}, {"amount": 2**53}),
    ],
)
def test_late_charge_refunded_without_what_its_email_needs_is_rejected(
    w, envelope, data
):
    """LCE-10: an ID that is no UUID in its canonical spelling, a contact
    the email cannot be sent to, or an amount the contract does not allow
    goes to the dead-letter queue at once, before the database and the mail
    server."""
    body = json.loads(refund_event(**data)[3]) | envelope
    with pytest.raises(Reject):
        # A store with no methods: asking anything of it fails the test.
        w.handler(store=object())(Delivery(json.dumps(body).encode()))
    assert w.mail.calls == 0


def test_late_charge_refunded_stores_no_contact(w):
    """LCE-11: a refund is neither the order's payment nor its failure, so
    its event neither stores a contact nor changes the one stored."""
    _, _, _, body = refund_event()
    w.handler()(Delivery(body))
    assert w.mail.calls == 1 and not contacts(w.conninfo)
    _, order_id, _, body = refund_event(
        customer={"email": "grace@example.com", "first_name": "Grace"}
    )
    w.store.save_contact(order_id, "ada@example.com", "Ada", datetime.now(UTC))
    stored = contacts(w.conninfo)
    w.handler()(Delivery(body))
    assert stored[0][:3] == (order_id, "ada@example.com", "Ada")
    assert contacts(w.conninfo) == stored


def test_late_charge_refunded_refused_leaves_the_stored_contact(w):
    """LCE-11: a refund email the mail server refuses for good is recorded
    as failed and marks no contact, since the event stored none."""
    refused = count(EMAILS_TOTAL, outcome="refused")
    event_id, order_id, _, body = refund_event(
        customer={"email": "grace@example.com", "first_name": "Grace"}
    )
    w.store.save_contact(order_id, "ada@example.com", "Ada", datetime.now(UTC))
    stored = contacts(w.conninfo)
    w.inbox.chaos(recipient=550)
    w.handler()(Delivery(body))
    w.inbox.chaos()
    assert w.sends() == [(event_id, "failed", 1, 550)]
    assert count(EMAILS_TOTAL, outcome="refused") == refused + 1
    assert contacts(w.conninfo) == stored
