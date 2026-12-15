"""The throwaway containers' credentials in a failing test's report."""

from labflow import containers


def test_connection_strings_are_redacted_in_reports(server):
    """A failing test's report shows a connection string as <redacted>, never
    its password."""
    conninfo = server.new_database()
    assert isinstance(conninfo, containers.Redacted)
    assert "password" in conninfo
    assert repr(conninfo) == "'<redacted>'", "a report would show the password"
