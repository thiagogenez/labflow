"""The settings Docker Compose gives the services email-worker depends on."""

from labflow import containers


def test_mailpit_keeps_emails_7_days_at_most():
    """Mailpit's inbox holds customers' addresses and order links, so it
    keeps no email longer than an event may live (D64); the test Mailpit runs
    with the same setting."""
    environment = containers.compose_service("mailpit")["environment"]
    assert environment["MP_MAX_AGE"] == "7d"
