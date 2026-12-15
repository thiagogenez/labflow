"""The HTTP API: shipping quotes beside the probes and metrics, with the
problem documents, request metrics and request log of libs/go's api and
httpserver packages."""

import logging
import re
import time
from collections.abc import Callable, Mapping
from http import HTTPStatus
from typing import Annotated, Literal

from fastapi import FastAPI, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from opentelemetry import trace
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field
from starlette.exceptions import HTTPException
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from shipping_api.rates import CURRENCY, MAX_WEIGHT_GRAMS, SPEEDS, ZONES, RateCards

# A plain decimal integer: no sign, leading zero, space or exponent.
_WEIGHT = re.compile(r"[1-9][0-9]{0,9}")
_ONCE = "the query takes zone, speed and weight_grams, each exactly once"
# What a refused parameter must be; a refusal never repeats what was sent.
_DETAILS = {
    "zone": f"zone must be one of {', '.join(ZONES)}",
    "speed": f"speed must be one of {', '.join(SPEEDS)}",
    "weight_grams": f"weight_grams must be an integer from 1 to {MAX_WEIGHT_GRAMS}",
}
# Served outside tracing, metrics and the request log, as in Go.
_PROBES = ("/healthz", "/readyz", "/metrics")
_METHODS = ("GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS")

# The names, labels, help and buckets of libs/go's httpserver, so one query
# reads every service. The buckets are client_golang's defaults, which
# prometheus_client's own differ from. Only the route's value differs: the
# path template here, where Go's pattern also starts with the method.
_REQUESTS = Counter(
    "http_server_requests_total",
    "HTTP requests served, by method, route pattern and status code.",
    ["method", "route", "code"],
)
_DURATION = Histogram(
    "http_server_request_duration_seconds",
    "HTTP request duration, by method and route pattern.",
    ["method", "route"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
)


def _plain_integer(value: str) -> str:
    """Refuses the spellings Pydantic would convert to an integer: a sign,
    a leading zero, spaces, an underscore and digits other than 0 to 9."""
    if not _WEIGHT.fullmatch(value):
        raise ValueError("not a plain decimal integer")
    return value


class _QuoteQuery(BaseModel):
    """The query of a quote: its three parameters and no other."""

    model_config = ConfigDict(extra="forbid")

    zone: Literal[*ZONES]
    speed: Literal[*SPEEDS]
    weight_grams: Annotated[
        int, BeforeValidator(_plain_integer), Field(ge=1, le=MAX_WEIGHT_GRAMS)
    ]


def _problem(
    status: int, detail: str = "", headers: Mapping[str, str] | None = None
) -> Response:
    """An RFC 9457 problem as libs/go/api writes it: type about:blank, the
    status text as title, and the trace ID, so a client's report leads to
    the logs."""
    body = {"type": "about:blank", "title": HTTPStatus(status).phrase, "status": status}
    if detail:
        body["detail"] = detail
    context = trace.get_current_span().get_span_context()
    if context.is_valid:
        body["trace_id"] = format(context.trace_id, "032x")
    return JSONResponse(
        body, status, headers=headers, media_type="application/problem+json"
    )


async def _http_error(_request: Request, error: HTTPException) -> Response:
    """An unknown path or method, with the Allow header of a 405."""
    return _problem(error.status_code, headers=error.headers)


async def _invalid_request(
    _request: Request, error: RequestValidationError
) -> Response:
    """A query the model refuses, as a 400 in place of FastAPI's 422: a
    missing or unknown parameter first, then the first invalid one."""
    errors = error.errors()
    if any(e["type"] in ("missing", "extra_forbidden") for e in errors):
        return _problem(HTTPStatus.BAD_REQUEST, _ONCE)
    return _problem(HTTPStatus.BAD_REQUEST, _DETAILS[errors[0]["loc"][-1]])


async def _internal_error(_request: Request, _error: Exception) -> Response:
    """A bug: the server logs the exception, the client learns nothing."""
    return _problem(HTTPStatus.INTERNAL_SERVER_ERROR, "internal error")


def _observe(app: ASGIApp, log: logging.Logger) -> ASGIApp:
    """Counts, times and logs every request but the probes under its route
    template: the path a client sent never becomes a label."""

    async def middleware(scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"] in _PROBES:
            await app(scope, receive, send)
            return
        start = time.perf_counter()
        status = int(HTTPStatus.INTERNAL_SERVER_ERROR)  # what an exception becomes

        async def keep_status(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = int(message["status"])
            await send(message)

        try:
            await app(scope, receive, keep_status)
        finally:
            elapsed = time.perf_counter() - start
            # The router leaves the route it matched in the scope.
            route = getattr(scope.get("route"), "path", "unmatched")
            method = scope["method"] if scope["method"] in _METHODS else "OTHER"
            _REQUESTS.labels(method, route, str(status)).inc()
            _DURATION.labels(method, route).observe(elapsed)
            log.info(
                "request",
                extra={
                    "method": method,
                    "route": route,
                    "status": status,
                    "duration_ms": int(elapsed * 1000),
                },
            )

    return middleware


def create_app(
    cards: RateCards, log: logging.Logger, stopping: Callable[[], bool]
) -> FastAPI:
    """The application over loaded rate cards; /readyz fails once stopping
    says that shutdown has begun."""
    # No OpenAPI schema, documentation pages or redirect to a path without
    # its trailing slash: any other path is a 404.
    app = FastAPI(openapi_url=None, redirect_slashes=False)
    app.add_middleware(_observe, log=log)
    app.add_exception_handler(HTTPException, _http_error)
    app.add_exception_handler(RequestValidationError, _invalid_request)
    app.add_exception_handler(Exception, _internal_error)

    @app.get("/v1/quotes")
    async def quote(
        request: Request, query: Annotated[_QuoteQuery, Query()]
    ) -> Response:
        """Prices a shipment. FastAPI validates the query against the model,
        and every refusal is a 400 problem."""
        # The model takes the last value of a repeated parameter.
        if len(request.query_params.multi_items()) > len(request.query_params):
            return _problem(HTTPStatus.BAD_REQUEST, _ONCE)
        amount = cards.amount(query.zone, query.speed, query.weight_grams)
        return JSONResponse(
            query.model_dump() | {"amount": amount, "currency": CURRENCY}
        )

    @app.get("/healthz")
    async def healthz() -> Response:
        """Liveness: the process answers."""
        return Response(status_code=HTTPStatus.NO_CONTENT)

    @app.get("/readyz")
    async def readyz() -> Response:
        """Readiness: the rate cards were loaded before the server started,
        so only shutdown takes it away."""
        if stopping():
            return _problem(HTTPStatus.SERVICE_UNAVAILABLE, "shutting down")
        return Response(status_code=HTTPStatus.NO_CONTENT)

    @app.get("/metrics")
    async def metrics() -> Response:
        """The Prometheus metrics of the process."""
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    # One span per request, open around everything above, so the request log
    # and every problem carry its trace ID. An inbound traceparent is its
    # parent: this service is internal. The probes are excluded by patterns
    # anchored at both ends: they are searched for in a URL that starts with
    # the Host header, where a client could otherwise write one to go untraced.
    FastAPIInstrumentor.instrument_app(
        app,
        excluded_urls=",".join(rf"^\w+://[^/]*{path}$" for path in _PROBES),
        exclude_spans=["receive", "send"],
    )
    return app
