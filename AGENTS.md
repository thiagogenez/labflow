# Repository Guidelines

## Purpose

LabFlow is the order-processing application that runs on [LabFlow Platform](https://github.com/thiagogenez/labflow-platform). The business layer is thin but realistic: it exists to produce real traffic, data and failure modes for platform and SRE practice. The plan and settled design decisions live in `labflow-platform/docs/`; read them before changing anything.

## Working Agreement

- When unsure about a decision, do not guess: run the `grilling` skill (rounds of numbered questions, each with a recommended answer) and wait for the learner's answers. Record settled decisions in `labflow-platform/docs/decisions.md`.
- Follow `labflow-platform/CONTRIBUTING.md`; the learner is its maintainer.
- The agent writes the application code. The learner reviews design decisions (event contracts, idempotency, retries) and walks through the code, but does not need to write it.
- Code, documentation and commit messages are in English; teaching is in Portuguese.
- Give the learner exactly one command per message, say what it should print, and wait for the output.
- Prefix agent shell commands with `rtk`; use `rtk proxy` when unfiltered output is needed.
- Keep the tree clean: scratch work stays out of the repository.
- `psp-simulator`, `supplier-simulator` and Mailpit stand in for external systems; say so wherever they appear. Never invent results or traffic.

## Service Conventions

- Configuration comes from environment variables, validated at startup; invalid configuration fails fast. A secret never travels in a variable's value: the service reads it from the file a `NAME_FILE` variable names (`config.Env.Secret`) and refuses `NAME` itself; connection URLs carry no password. Tests generate random credentials and publish their ports on 127.0.0.1 only.
- HTTP services expose `/healthz` (liveness), `/readyz` (dependencies ready) and `/metrics` (Prometheus). Workers expose the same endpoints on an admin port.
- HTTP APIs are REST at the level of resources, methods and status codes: paths name things under `/v1`, `GET` only reads, and errors are RFC 9457 problem documents. An operation that is not creating, reading or deleting a resource is a `POST` to an action path under it, such as `/v1/payments/{order_id}/cancel`; answers carry no hypermedia links. A call is for a question that needs its answer now, an event for a fact that already happened.
- Every outbound call has an explicit timeout. Shut down gracefully on SIGTERM within the termination grace period.
- Logs are structured JSON on stdout with the W3C trace ID as correlation ID. Every service installs the OpenTelemetry SDK and configures its exporter only through the standard `OTEL_*` environment variables. Public entry points start a new trace and keep an inbound `traceparent` only as a link; consumers process each event as a child of its `traceparent`, so one trace ID follows each request, such as a checkout or a refund, through every service it reaches; `subject` ties together the traces of one order. Order, user and event IDs never become metric labels.
- Events are CloudEvents 1.0 in structured JSON mode (message content type `application/cloudevents+json`), described by JSON Schema in `contracts/events/`. `id` is the event ID, `type` carries the major version (`labflow.order.placed.v1`), `subject` is the order ID and `traceparent` carries the trace context. Schemas are closed, and producer tests validate every event against them with format assertion on and check the amount sums a schema cannot express; consumers never validate, ignore unknown fields and tolerate unknown enum values. Fields are added as optional, never repurposed; an incompatible change is a new major `type`, published alongside the old one until every consumer has moved.
- Events carry only the personal data email-worker needs. Logs identify an event by `id`, `type`, `subject` and trace ID, never by its `data`; among consumers, only email-worker stores `data.customer`; broker queues, dead-letter queues and published outbox rows keep events for at most 7 days.
- Delivery is at least once and unordered. Consumers are idempotent, keeping processed-event records longer than an event can stay in the broker, retry and dead-letter queues combined, and tolerate reordering: they apply only valid state transitions, retry an event whose prerequisite has not arrived yet with backoff up to a limit before dead-lettering it, or keep aggregates commutative. Queues, bindings and topics exist before producers run; RabbitMQ publishes are `mandatory`, and Kafka consumers start from the earliest offset. State changes that emit events use the transactional outbox.
- Request bodies and event fields are untrusted input: reject control characters in customer-supplied text, and email templates autoescape.
- The broker is selected by `BROKER` (`rabbitmq`, `kafka` or `sqs`) behind one small adapter per language. Exactly one broker per deployment.
- Card numbers never reach LabFlow services; only provider tokens do.

## Python Rules

- Python 3.14 in a repository-local `.venv` managed by uv. Dependencies are hash-pinned (`--generate-hashes`) and installed from binary wheels only.
- Ruff with its upstream default rules is the linter; Black with its default stable style (88 columns) is the only formatter. Do not also run Ruff formatting or add rule overrides without an agreed reason.
- Pylint default diagnostics run on every versioned Python file, including scripts. The editor, the hook and CI use the same configuration.
- Install each Python service package in editable mode. Never inject `sys.path` or suppress E0401 to hide an import problem.
- Each package (`libs/python`, `services/<name>`) has a `pyproject.toml` built by hatchling, with an empty `[tool.ruff]` table so Ruff groups imports alike from any directory. A service's hash-pinned `requirements.txt` comes from `make lock`; `make setup` installs every package and pin into `.venv`. Pylint runs from each package's directory (`scripts/lint_python_packages.sh`).
- A Python service runs as `service` (`/service` in its image, as in the Go images) and ships its goose SQL files in `migrations/<set>/`, applied from its `<service>-migrations` image (`services/migrations.Dockerfile`), never from its own.
- Integration tests run against real PostgreSQL, RabbitMQ and Mailpit through `labflow.containers`, with Docker Compose's images and settings, random passwords and ports on 127.0.0.1 only.
- Tests are `tests/test_<module>.py`, one file per module tested (`test_main.py` for `__main__.py`; `test_compose.py` for the Docker Compose settings a service depends on, which no module holds), with pytest, run from each package's directory: plain `assert`, `pytest.raises` for failures, `parametrize` for input cases, fixtures for shared setup. Preserve existing cases when refactoring.
- `snake_case` modules, functions and script filenames; `PascalCase` classes.

## Go Rules

- Go 1.27.x, pinned with `go` and `toolchain` in each service's `go.mod`; one module per service, sharing `libs/go` through a `replace` directive.
- gofmt and goimports formatting; golangci-lint v2 with the `standard` linter set plus revive's `exported` and `package-comments` rules, so every package and exported name has a doc comment; `go test -race ./...`.
- The editor matches CI: VS Code uses golangci-lint v2 as its lint tool, so it underlines exactly what CI rejects. Shared settings live in `.vscode/`.
- Integration tests run against real PostgreSQL and RabbitMQ in throwaway containers (`libs/go/pgtest`, `libs/go/rabbitmqtest`, Testcontainers), RabbitMQ with Docker Compose's definitions file; `make test` runs every module with `-race`.
- Table-driven tests with the standard `testing` package. Wrap errors with `%w`; pass `context.Context` first on I/O paths; no mutable globals.

## Images

Multi-arch (arm64, amd64), built in CI on native runners, scanned with Trivy (failing on critical findings), signed with cosign keyless, and promoted by digest through a pull request to `labflow-platform`. Go services use distroless or static base images; Python services use slim images. Containers run as non-root with a read-only root filesystem.

## Quality Gates

Add Python, Go and Dockerfile hooks with the first files of each type.
