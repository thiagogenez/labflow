"""The confirmation email: content, headers, and event fields as untrusted
input."""

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from email_worker import render

EXAMPLE = (
    Path(__file__).resolve().parents[3]
    / "contracts/events/examples/labflow.order.placed.v1.json"
)
NOW = datetime(2026, 11, 20, 10, 16, tzinfo=UTC)
LINK = "https://shop.example/orders/o1#token=t"


def data(**customer: str) -> dict:
    """The example event's data, with customer fields replaced."""
    d = json.loads(EXAMPLE.read_bytes())["data"]
    d["customer"] |= customer
    return d


def parts(message) -> tuple[str, str]:
    """The text and HTML alternatives."""
    text = message.get_body(("plain",)).get_content()
    html = message.get_body(("html",)).get_content()
    return text, html


def test_confirmation():
    """Headers, amounts and link, in both alternatives."""
    message = render.order_confirmation("e1", NOW, data(), LINK)
    assert message["From"] == "LabFlow <orders@labflow.example>"
    assert message["To"] == "ada@example.com"
    assert message["Subject"] == "Your LabFlow order is confirmed"
    assert message["Message-ID"] == "<e1@labflow.example>"
    assert message["Date"] == "Fri, 20 Nov 2026 10:16:00 +0000"
    text, html = parts(message)
    for part in (text, html):
        assert "Hello Ada," in part
        assert "Adjustable pipette, 10 to 100 µL" in part
        assert "€89.00" in part and "€37.50" in part and "€5.90" in part
        assert "€181.40" in part
        assert LINK in part


def test_html_escapes_customer_text():
    """A name that is markup shows as text in HTML and stays as typed in the
    text alternative."""
    text, html = parts(
        render.order_confirmation("e1", NOW, data(first_name="<b>Ada</b>"), LINK)
    )
    assert "&lt;b&gt;Ada&lt;/b&gt;" in html and "<b>Ada</b>" not in html
    assert "Hello <b>Ada</b>," in text


@pytest.mark.parametrize(
    "email",
    [
        "ada@example.com\r\nBcc: eve@example.com",
        "ada@example.com\nX: y",
        "not an address",
    ],
)
def test_headers_refuse_injection(email):
    """An address that would add a header, or is no address, is refused."""
    with pytest.raises(ValueError):
        render.order_confirmation("e1", NOW, data(email=email), LINK)


@pytest.mark.parametrize(
    "cents, want", [(0, "€0.00"), (5, "€0.05"), (123456, "€1,234.56")]
)
def test_euros(cents, want):
    """Amounts in cents as euros."""
    assert render.euros(cents) == want


FAILED = (
    Path(__file__).resolve().parents[3]
    / "contracts/events/examples/labflow.order.payment_failed.v1.json"
)


def failed(**change) -> dict:
    """The payment_failed example's data, with members replaced."""
    return json.loads(FAILED.read_bytes())["data"] | change


def failure(**change) -> tuple[str, str]:
    """The failure email's text and HTML alternatives."""
    return parts(render.payment_failed("e1", NOW, failed(**change), LINK))


def test_payment_failed_says_the_card_was_declined():
    """MAIL-02: the sentence for a declined card."""
    for part in failure(reason="declined"):
        assert "Your card was declined, so you have not been charged." in part
        assert "We could not confirm your payment" not in part


def test_payment_failed_says_the_order_was_cancelled():
    """MAIL-03: the sentence for a payment that never settled."""
    for part in failure(reason="timed_out"):
        assert (
            "We could not confirm your payment, so we cancelled the order."
            " If a charge still appears, we refund it automatically and email you."
        ) in part
        assert "Your card was declined" not in part


def test_payment_failed_says_the_order_was_not_placed():
    """MAIL-04: the closing sentence, whatever the reason."""
    for reason in ("declined", "timed_out", "something_new"):
        for part in failure(reason=reason):
            assert "Your order was not placed. You can order again at any time." in part


@pytest.mark.parametrize("reason", ["something_new", "", None, 7, [], {}])
def test_payment_failed_with_an_unknown_reason_promises_nothing(reason):
    """MAIL-05: a reason this version does not know gets the neutral
    sentence, and neither of the two that say what happened to the money."""
    for part in failure(reason=reason):
        assert "We could not complete your payment." in part
        assert "you have not been charged" not in part
        assert "we refund it automatically" not in part


def test_payment_failed_html_escapes_the_first_name():
    """MAIL-09: a name that is markup shows as text in HTML."""
    text, html = failure(
        customer={"email": "ada@example.com", "first_name": "<b>Ada</b>"}
    )
    assert "&lt;b&gt;Ada&lt;/b&gt;" in html and "<b>Ada</b>" not in html
    assert "Hello <b>Ada</b>," in text


def test_payment_failed_subject():
    """MAIL-11: the subject, with the confirmation's sender and message ID."""
    message = render.payment_failed("e1", NOW, failed(), LINK)
    assert message["Subject"] == "Your LabFlow order was not placed"
    assert message["From"] == "LabFlow <orders@labflow.example>"
    assert message["Message-ID"] == "<e1@labflow.example>"


REFUNDED = FAILED.with_name("labflow.order.late_charge_refunded.v1.json")


def refund(**change):
    """The refund email for the late_charge_refunded example's data, with
    members replaced."""
    refunded = json.loads(REFUNDED.read_bytes())["data"] | change
    return render.late_charge_refunded("e1", NOW, refunded, LINK)


def test_late_charge_refunded_says_the_charge_was_refunded():
    """LCE-05: the sentences, with the amount and the order link."""
    for part in parts(refund()):
        assert (
            "Your bank charged your card for an order we had cancelled."
            " We have refunded the full amount."
            " It can take up to 10 business days to show on your statement."
        ) in part
        assert "€181.40" in part and LINK in part


def test_late_charge_refunded_html_escapes_the_first_name():
    """LCE-09: a name that is markup shows as text in HTML."""
    text, html = parts(
        refund(customer={"email": "ada@example.com", "first_name": "<b>Ada</b>"})
    )
    assert "&lt;b&gt;Ada&lt;/b&gt;" in html and "<b>Ada</b>" not in html
    assert "Hello <b>Ada</b>," in text


def test_late_charge_refunded_subject():
    """LCE-04: the subject, with the other emails' sender and message ID."""
    message = refund()
    assert message["Subject"] == "We refunded a charge for your LabFlow order"
    assert message["From"] == "LabFlow <orders@labflow.example>"
    assert message["To"] == "ada@example.com"
    assert message["Message-ID"] == "<e1@labflow.example>"
