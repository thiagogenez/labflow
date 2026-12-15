"""The HTTP API: quotes and their refusals, problem documents, the probes,
request metrics, the request log, tracing, and the shared contract (D55)."""

import json
import logging
from pathlib import Path

import pytest
from prometheus_client import CONTENT_TYPE_LATEST, REGISTRY

CONTRACT = json.loads(
    (Path(__file__).resolve().parents[3] / "contracts/shipping-quote.json").read_text(
        encoding="utf-8"
    )
)
QUOTE = "/v1/quotes?zone=DE&speed=standard&weight_grams=450"
ONCE = "the query takes zone, speed and weight_grams, each exactly once"
WEIGHT = "weight_grams must be an integer from 1 to 1000000000"
TRACE_ID = "0af7651916cd43dd8448eb211c80319c"
PARENT_ID = "b7ad6b7169203331"
TRACEPARENT = {"traceparent": f"00-{TRACE_ID}-{PARENT_ID}-01"}


@pytest.mark.parametrize("example", CONTRACT["quotes"])
def test_contract_quotes(client, example):
    """Every request of the shared examples gets exactly its response."""
    response = client.get("/v1/quotes", params=example["request"])
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    body = response.json()
    assert body == example["response"]
    # 490.0 equals 490 here, and order-api's decoder refuses it.
    assert isinstance(body["amount"], int) and isinstance(body["weight_grams"], int)


def test_the_heaviest_weight_is_the_last_accepted(client):
    """1,000,000,000 g is quoted, and one gram more is refused."""
    url = "/v1/quotes?zone=DE&speed=standard&weight_grams="
    assert client.get(f"{url}1000000000").status_code == 200
    assert client.get(f"{url}1000000001").status_code == 400


@pytest.mark.parametrize(
    "query, want_detail",
    [
        ("zone=XX&speed=standard&weight_grams=100", "zone must be one of DE, EU-1"),
        ("zone=de&speed=standard&weight_grams=100", "zone must be one of DE, EU-1"),
        ("zone=&speed=standard&weight_grams=100", "zone must be one of DE, EU-1"),
        ("zone=DE&speed=overnight&weight_grams=100", "speed must be one of standard"),
        ("zone=DE&speed=&weight_grams=100", "speed must be one of standard"),
        ("zone=DE&speed=standard&weight_grams=0", WEIGHT),
        ("zone=DE&speed=standard&weight_grams=-5", WEIGHT),
        ("zone=DE&speed=standard&weight_grams=1.5", WEIGHT),
        ("zone=DE&speed=standard&weight_grams=1000000001", WEIGHT),
        ("zone=DE&speed=standard&weight_grams=" + "9" * 5000, WEIGHT),
        ("zone=DE&speed=standard&weight_grams=", WEIGHT),
        ("zone=DE&speed=standard&weight_grams=heavy", WEIGHT),
        ("zone=DE&speed=standard&weight_grams=1e3", WEIGHT),
        ("zone=DE&speed=standard&weight_grams=%2B5", WEIGHT),
        ("zone=DE&speed=standard&weight_grams=0100", WEIGHT),
        ("zone=DE&speed=standard&weight_grams=%20100", WEIGHT),
        ("zone=DE&speed=standard&weight_grams=1_000", WEIGHT),
        # Arabic-Indic digits, which int() would read as 100.
        ("zone=DE&speed=standard&weight_grams=%D9%A1%D9%A0%D9%A0", WEIGHT),
        ("zone=DE&speed=standard", ONCE),
        ("zone=DE&weight_grams=100", ONCE),
        ("speed=standard&weight_grams=100", ONCE),
        ("", ONCE),
        ("zone=DE&speed=standard&weight_grams=100&country=DE", ONCE),
        ("zone=DE&zone=EU-1&speed=standard&weight_grams=100", ONCE),
        ("zone=DE&speed=standard&speed=standard&weight_grams=100", ONCE),
        ("zone=DE&speed=standard&weight_grams=100&weight_grams=100", ONCE),
    ],
)
def test_an_invalid_query_is_a_400_problem(client, query, want_detail):
    """An unknown zone or speed, a weight that is no integer from 1 to
    1000000000, and a missing, unknown or repeated parameter are refused
    with the reason."""
    response = client.get(f"/v1/quotes?{query}")
    assert response.status_code == 400
    assert response.headers["content-type"] == "application/problem+json"
    assert response.json()["detail"].startswith(want_detail)


def test_a_problem_has_the_shape_of_libs_go_api(client):
    """An RFC 9457 problem: type about:blank, the status text as title, the
    status, a detail and the trace ID, here the caller's own."""
    response = client.get(
        "/v1/quotes?zone=DE&speed=standard&weight_grams=0", headers=TRACEPARENT
    )
    assert response.status_code == 400
    assert response.headers["content-type"] == "application/problem+json"
    assert response.json() == {
        "type": "about:blank",
        "title": "Bad Request",
        "status": 400,
        "detail": WEIGHT,
        "trace_id": TRACE_ID,
    }


@pytest.mark.parametrize(
    "request_line, want_status, want_title, want_allow",
    [
        ("GET /", 404, "Not Found", None),
        ("GET /v1/quotes/", 404, "Not Found", None),
        ("GET /v1/quote", 404, "Not Found", None),
        ("GET /docs", 404, "Not Found", None),
        ("GET /openapi.json", 404, "Not Found", None),
        ("POST /v1/quotes", 405, "Method Not Allowed", "GET"),
        ("DELETE /v1/quotes", 405, "Method Not Allowed", "GET"),
    ],
)
def test_unknown_paths_and_methods_are_problems(
    client, request_line, want_status, want_title, want_allow
):
    """A 404 and a 405 are problems without a detail, the 405 with Allow."""
    response = client.request(*request_line.split())
    assert response.status_code == want_status
    assert response.headers["content-type"] == "application/problem+json"
    assert response.headers.get("allow") == want_allow
    problem = response.json()
    assert len(problem.pop("trace_id")) == 32
    assert problem == {
        "type": "about:blank",
        "title": want_title,
        "status": want_status,
    }


def count(name: str, **labels: str) -> float:
    """A sample of the default registry, 0 before its first observation."""
    return REGISTRY.get_sample_value(name, labels) or 0


def test_a_bug_is_a_500_problem_and_is_counted(new_client):
    """An exception in a handler answers as a problem that says nothing of
    the cause, and counts as a 500 under its route."""

    def boom():
        raise RuntimeError("s3cret")

    client = new_client(raise_server_exceptions=False)
    client.app.add_api_route("/boom", boom)
    labels = {"method": "GET", "route": "/boom", "code": "500"}
    before = count("http_server_requests_total", **labels)
    response = client.get("/boom")
    assert response.status_code == 500
    assert response.headers["content-type"] == "application/problem+json"
    problem = response.json()
    assert len(problem.pop("trace_id")) == 32
    assert problem == {
        "type": "about:blank",
        "title": "Internal Server Error",
        "status": 500,
        "detail": "internal error",
    }
    assert count("http_server_requests_total", **labels) == before + 1


def test_probes_answer_while_the_service_runs(client):
    """Alive and, with the rate cards loaded, ready."""
    for path in ("/healthz", "/readyz"):
        response = client.get(path)
        assert (response.status_code, response.content) == (204, b"")


def test_not_ready_once_shutdown_starts(new_client):
    """During shutdown /readyz fails, so load balancers stop routing here,
    while the service stays alive and keeps answering."""
    client = new_client(stopping=True)
    response = client.get("/readyz")
    assert response.status_code == 503
    assert response.headers["content-type"] == "application/problem+json"
    assert response.json() == {
        "type": "about:blank",
        "title": "Service Unavailable",
        "status": 503,
        "detail": "shutting down",
    }
    assert client.get("/healthz").status_code == 204
    assert client.get(QUOTE).status_code == 200


def test_requests_are_counted_under_their_route_never_their_url(client):
    """The labels are those of libs/go's httpserver: method, route and code.
    A path no route matches is "unmatched", and an unknown method "OTHER"."""
    quoted = {"method": "GET", "route": "/v1/quotes"}
    cases = [
        ("GET", QUOTE, quoted | {"code": "200"}),
        ("GET", "/v1/quotes?zone=XX", quoted | {"code": "400"}),
        (
            "POST",
            "/v1/quotes",
            {"method": "POST", "route": "/v1/quotes", "code": "405"},
        ),
        ("GET", "/zzqx/42", {"method": "GET", "route": "unmatched", "code": "404"}),
        ("BREW", "/zzqx", {"method": "OTHER", "route": "unmatched", "code": "404"}),
    ]
    before = [count("http_server_requests_total", **labels) for _, _, labels in cases]
    timed = count("http_server_request_duration_seconds_count", **quoted)
    for method, url, _ in cases:
        client.request(method, url)
    after = [count("http_server_requests_total", **labels) for _, _, labels in cases]
    assert after == [n + 1 for n in before]
    assert count("http_server_request_duration_seconds_count", **quoted) == timed + 2

    response = client.get("/metrics")
    assert response.status_code == 200
    assert response.headers["content-type"] == CONTENT_TYPE_LATEST
    assert "http_server_requests_total{" in response.text
    assert "http_server_request_duration_seconds_bucket{" in response.text
    assert "zzqx" not in response.text
    assert "weight_grams" not in response.text


def test_the_probes_are_not_counted(client):
    """/healthz, /readyz and /metrics stay out of the request metrics."""
    for path in ("/healthz", "/readyz", "/metrics"):
        client.get(path)
    routes = {
        sample.labels["route"]
        for metric in REGISTRY.collect()
        if metric.name.startswith("http_server_request")
        for sample in metric.samples
    }
    assert routes.isdisjoint({"/healthz", "/readyz", "/metrics"})


def test_a_request_is_one_span_under_the_callers_trace(client, spans):
    """An inbound traceparent is the parent, the span is named after the
    route, and the probes are not traced."""
    client.get(QUOTE, headers=TRACEPARENT)
    client.get("/healthz", headers=TRACEPARENT)
    client.get("/readyz", headers=TRACEPARENT)
    client.get("/metrics", headers=TRACEPARENT)
    (span,) = spans.get_finished_spans()
    assert span.name == "GET /v1/quotes"
    assert span.attributes["http.route"] == "/v1/quotes"
    assert format(span.context.trace_id, "032x") == TRACE_ID
    assert format(span.parent.span_id, "016x") == PARENT_ID


def test_a_request_is_logged_once_with_its_route(client, caplog):
    """One record per request, as in Go, with the route and not the query;
    none for a probe."""
    with caplog.at_level(logging.INFO, logger="shipping-api"):
        client.get(QUOTE)
        client.get("/healthz")
    (record,) = caplog.records
    assert record.getMessage() == "request"
    assert (record.method, record.route, record.status) == ("GET", "/v1/quotes", 200)
    assert isinstance(record.duration_ms, int)
    assert "weight_grams" not in json.dumps(vars(record), default=str)


def test_a_host_header_cannot_hide_a_request_from_tracing(client, spans):
    """The instrumentation matches its exclusions against a URL that starts
    with the Host header, which the client writes."""
    client.get(QUOTE, headers={"host": "x/healthz"})
    client.get(QUOTE + "&unknown=/metrics")
    assert [span.name for span in spans.get_finished_spans()] == ["GET /v1/quotes"] * 2
