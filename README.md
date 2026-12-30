# LabFlow

[![ci](https://github.com/thiagogenez/labflow/actions/workflows/ci.yml/badge.svg)](https://github.com/thiagogenez/labflow/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

An event-driven order-processing system: a small shop with checkout, payments, shipping quotes, refunds, stock, email and analytics. Services in Go and Python exchange events through one message broker per deployment, chosen with `BROKER=rabbitmq|kafka|sqs`.

LabFlow is the application half of a public Platform Engineering and SRE learning lab. Its job is to produce realistic traffic, data and failures for the platform in [labflow-platform](https://github.com/thiagogenez/labflow-platform), where the plan, design decisions and runbooks live. It serves no real customers. The payment provider, the supplier and the mail server are simulations.

## Status

Implementation started on 2026-11-20. This table is the source of truth for what exists.

| Capability | Status |
| --- | --- |
| Quality gate (pre-commit hooks, commit-message checks, CI) | Running in CI |
| Contribution workflow (pull request template, ticket references, pull request check) | Running in CI |
| Event contracts (CloudEvents JSON Schema) | `order.placed`, `order.payment_failed`, `order.late_charge_refunded` and `payment.late_charge_refunded` validated by the hooks and by their producers' tests; the others land with their producers |
| Payments: `psp-simulator` and `payment-api` in Docker Compose; `payment-api` cancels a charge on request and refunds one that succeeds after its cancellation | Compose tested locally; Go tests in CI |
| Checkout: `order-api` (catalogue, quotes, orders, outbox, payment reconciler, consumer of late-charge refunds) in Docker Compose | Compose tested locally; Go tests in CI |
| Shipping: `shipping-api` quotes from rate cards, and `order-api` falls back to its flat rate, in Docker Compose | Compose tested locally; Python and Go tests in CI |
| Email: `email-worker` sends order confirmations, payment-failure emails and late-charge refund emails through Mailpit in Docker Compose | Compose tested locally; Python tests in CI |
| Other services (stock, analytics, storefront) | Planned |
| Message broker adapters (RabbitMQ, Kafka, SNS + SQS) | RabbitMQ: `order-api` publishes `order.placed` through its outbox, in Docker Compose; Kafka and SNS + SQS planned |
| Signed multi-arch images on GHCR | Planned |

## Services


| Service | Language | Role |
| --- | --- | --- |
| `storefront` | Static HTML and JavaScript | Shop UI without login: catalog, cart, checkout, order status, refunds |
| `order-api` | Go | Catalog, server-side cart, checkout, orders and refund requests; transactional outbox |
| `payment-api` | Go | Charges orders through the payment provider, settles charges whose outcome is still unknown, cancels a charge on request and refunds one that succeeds after its cancellation; customer refunds and the provider's signed webhooks come later |
| `shipping-api` | Python | Shipping quotes by weight, destination zone and speed |
| `inventory` | Go | Stock allocation and backorders; goods receipts and automatic replenishment |
| `email-worker` | Python | Order confirmation, backorder and refund emails |
| `analytics-worker` | Python | Revenue per minute and top products, net of VAT and refunds |
| `psp-simulator` | Go | Simulated external card payment provider, treated as a black box: card tokens, charges and test cards |
| `supplier-simulator` | Go | Simulated external supplier: accepts purchase orders and delivers stock after a lead time |

## Order Flow

Target design, not yet implemented:

```mermaid
sequenceDiagram
    autonumber
    participant B as Browser
    participant P as psp-simulator
    participant O as order-api
    participant S as shipping-api
    participant Pay as payment-api
    participant Q as Broker
    participant W as inventory / email / analytics
    B->>P: card details
    P-->>B: token
    B->>O: POST /v1/orders (Idempotency-Key, token)
    O->>S: shipping quote (timeout, flat-rate fallback)
    O->>O: save order as pending_payment
    O->>Pay: charge (idempotency key = order ID)
    Pay->>P: charge token
    O->>O: mark paid + outbox event, one transaction
    O-->>B: 201 Created (402 declined, 202 still pending)
    O->>Q: order.placed (outbox relay)
    Q->>W: deliver to each consumer
```

A reconciler in order-api reads the charge's current state from payment-api, which keeps it up to date, and resubmits the charge only when payment-api has no record of it. After 15 minutes unresolved, order-api asks payment-api to cancel the charge and follows its answer: a charge that already succeeded takes the paid path, a recorded cancellation fails the order, and an unanswered cancellation stays under reconciliation. An order that answered 202 and then fails emits `order.payment_failed`, so the customer is emailed, and payment-api refunds any charge that succeeds after its cancellation.

## Events

Events are [CloudEvents](https://cloudevents.io/) whose JSON Schema contracts live in [`contracts/events/`](contracts/events/). On Kafka, each producer writes to its own topic (`orders`, `payments`, `inventory`) keyed by order ID; on RabbitMQ, the routing key is the event type. Delivery is at least once and unordered, so every consumer is idempotent and tolerates reordering.

| Event type | Producer | Consumers |
| --- | --- | --- |
| `labflow.order.placed.v1` | `order-api` | `inventory`, `email-worker`, `analytics-worker` |
| `labflow.order.payment_failed.v1` | `order-api` | `email-worker` |
| `labflow.refund.requested.v1` | `order-api` | `payment-api` |
| `labflow.payment.refunded.v1` | `payment-api` | `order-api` |
| `labflow.payment.refund_failed.v1` | `payment-api` | `order-api` |
| `labflow.refund.completed.v1` | `order-api` | `inventory`, `email-worker`, `analytics-worker` |
| `labflow.refund.failed.v1` | `order-api` | `email-worker` |
| `labflow.payment.late_charge_refunded.v1` | `payment-api` | `order-api` |
| `labflow.order.late_charge_refunded.v1` | `order-api` | `email-worker` |
| `labflow.inventory.allocated.v1` | `inventory` | `order-api`, `email-worker` |
| `labflow.inventory.backorder_allocated.v1` | `inventory` | `order-api`, `email-worker` |

## Run Locally

Needs Docker and Go. Run `make setup` once, then start everything:

```sh
make up
```

`make up` first generates the stack's passwords and keys in `.secrets/`, which Git ignores: a random value per file, which services read as files, never from environment values. `make rotate-secrets` replaces them all and restarts the stack with them; rotating `order-token-key` invalidates every order link already sent.

| Address | Service |
| --- | --- |
| <http://localhost:8082> | `order-api`, the shop's public API |
| <http://localhost:8081> | `payment-api` |
| <http://localhost:8083> | `shipping-api`, which only `order-api` calls |
| <http://localhost:8090> | `psp-simulator`, the simulated payment provider |
| <http://localhost:15672> | RabbitMQ management UI; sign in as `admin` with the password in `.secrets/rabbitmq-admin` |
| <http://localhost:8025> | Mailpit, the simulated mail server; sign in as `admin` with the password in `.secrets/mailpit-ui` |
| <http://localhost:16686> | Jaeger, the trace viewer |

Order with a test card: list the products, ask for a quote, then pay exactly the total the quote showed.

```sh
curl -s localhost:8082/v1/products | jq -c '.products[] | {sku, name, unit_price_gross}'
lines='[{"sku":"PIP-ADJ-100","quantity":1},{"sku":"BOOK-LABTECH","quantity":1}]'
total=$(curl -s localhost:8082/v1/quotes -H 'Content-Type: application/json' \
  -d "{\"shipping_country\":\"DE\",\"shipping_speed\":\"standard\",\"lines\":$lines}" | jq .totals.gross_amount)
publishable_key=pk_test_local # the local test key set in compose.yaml
card=$(docker compose exec -T psp-simulator /service cards --brand visa --outcome approve)
token=$(curl -s localhost:8090/v1/tokens -H "Authorization: Bearer $publishable_key" \
  -H 'Content-Type: application/json' -d "$card" | jq -r .id)
curl -s localhost:8082/v1/orders -H "Idempotency-Key: \"$(uuidgen)\"" -H 'Content-Type: application/json' -d @- <<JSON
{"customer": {"email": "ada@example.com", "first_name": "Ada", "last_name": "Lovelace"},
 "shipping_address": {"line1": "Musterstraße 1", "line2": "", "postal_code": "10115", "city": "Berlin", "country": "DE"},
 "shipping_speed": "standard", "lines": $lines, "payment_token": "$token", "expected_total": $total}
JSON
```

The answer carries the order and its `access_token`; `GET /v1/orders/{order_id}` with `Authorization: Bearer <access_token>` reads it back. A total that no longer matches the quote gets 409 `price_changed` with the new quote, and nothing is charged.

Shipping costs what shipping-api quotes for the order's zone, speed and weight, from the rate cards in [`rate-cards.json`](services/shipping-api/src/shipping_api/rate-cards.json): `curl -s 'localhost:8083/v1/quotes?zone=DE&speed=standard&weight_grams=1060'`. order-api makes one call and waits 150 ms for its answer; without a usable one it charges its own flat rate, and the answer's `shipping.rate_source` says which it was, `quote` or `flat_rate`. To watch the fallback, run `docker compose stop shipping-api`, which refuses every call at once, or `docker compose pause shipping-api`, which makes each call wait the whole timeout: after five failures in a row a circuit breaker stops the calls for 10 seconds, then lets one through to see whether shipping-api is back. `docker compose start shipping-api` or `docker compose unpause shipping-api` brings it back. `order_shipping_quotes_total` on order-api's `/metrics` counts the quoted, failed, rejected and skipped prices.

The fallback changes the total only when the two prices differ. The order above weighs 1060 g, in the band up to 5 kg, which costs the flat rate, so it completes at the same total either way. An order of at most 1 kg (a single `PIP-ADJ-100`, for one) sent by standard shipping is quoted 1.00 less than the flat rate: quoted before the failure and checked out after it, it gets the 409 above with the flat-rate total, and completes once that total is sent under a new `Idempotency-Key`.

The test cards are fictitious and work only against `psp-simulator`, which validates them like a real provider (check digit, brand, expiry, security code). `--brand` is `visa`, `mastercard` or `amex`; `--outcome` chooses what happens:

| Outcome | psp-simulator | order-api answers |
| --- | --- | --- |
| `approve` | charges at once | 201, paid; `order.placed` is published to RabbitMQ |
| `decline` | refuses: insufficient funds | 402, with the order |
| `slow` | charges after 10 seconds | 202, pending |
| `pending` | pending, approved after 30 seconds | 202, pending |
| `pending_decline` | pending, refused after 30 seconds | 202, pending |
| `pending_uncancelable` | pending, refuses a cancellation, approved after 30 seconds | 202, pending |
| `pending_late` | pending, accepts a cancellation, yet approved after 30 seconds | 202, pending |
| `refund_pending` | charges at once; a refund is pending, done after 30 seconds | 201, paid |
| `refund_failed` | charges at once; refuses a refund | 201, paid |

A 202 order settles without the customer: order-api's reconciler reads its payment from payment-api 15 seconds after the order, then at waits that grow to a minute, and marks the order paid, publishing `order.placed`, or failed. When payment-api has no record of the order, because the checkout's charge never reached it, the reconciler sends the charge again. An order the reconciler fails publishes `labflow.order.payment_failed.v1`, and its customer, who left the checkout without an answer, gets an email saying whether the card was declined or the payment never settled; a card declined at checkout gets none. A checkout repeated for an order that is past its give-up time charges nothing either. For 24 hours a repeat under the same key gets the checkout's stored first answer, often the 202; `GET /v1/orders/<order_id>` shows the order as it stands. Once that stored answer is gone, a repeat for an order that failed for lack of confirmation answers 402 `payment_not_confirmed`, not a decline. On order-api's `/metrics`, `orders_pending_payment` and `orders_pending_payment_oldest_age_seconds` show the orders still waiting, and `order_payment_reconciliations_total` what each reconciliation found.

The reconciler gives up on a charge after 15 minutes, by asking payment-api to cancel it, and keeps asking every minute while the provider has not confirmed the cancellation. Every test card settles within 30 seconds, sooner than any give-up time order-api accepts, so on a healthy stack no order reaches it. To watch it, start the stack with `PAYMENT_GIVE_UP_AFTER=1m make up`, run `docker compose stop payment-api`, check out, wait more than a minute and run `docker compose start payment-api`: within the next minute the order reads `payment_failed`, payment-api holds a cancelled payment for it, and the failure email is in Mailpit. You can also ask by hand: `curl -s -X POST localhost:8081/v1/payments/<order_id>/cancel`. The call takes no `Idempotency-Key`, because it answers the payment as it stands and repeating it is safe: `cancelled`, `succeeded` or `failed` when the charge had already settled, or 202 `pending` when the provider did not answer, would not cancel yet, or has not yet told payment-api which charge it holds. A `pending_uncancelable` card gets that 202; its payment then succeeds, and the reconciler marks its order paid. A cancellation is final: a charge request for that order gets 409 `payment_cancelled` and never reaches the provider. The key of a charge request must be its order's ID, so for 24 hours a repeat gets the answer stored for the order's first request instead, which may be an earlier 202; the payment itself reads `cancelled`. Every payment-api route, this one included, is open to whatever reaches the Compose network; restricting them to order-api comes with the service mesh.

A provider can still report a charge as paid after it confirmed the cancellation, which a `pending_late` card imitates. payment-api therefore reads a cancelled charge again for 24 hours, at growing intervals, and when it finds it paid, refunds it and publishes `labflow.payment.late_charge_refunded.v1` once the provider confirms the refund. If the last of those reads gets no clear answer, it is repeated every hour until 48 hours after the cancellation, then given up and counted in `payment_cancelled_charge_watches_abandoned_total`. Whoever then finds at the provider that the charge was paid, or may still be, runs `docker compose exec payment-api /service watch-charge <order_id>`, and payment-api reads the charge again and refunds it if it was. A refund the provider does not answer is tried three times, 10 minutes apart; after that, when the provider refuses it, or when it has been pending for 5 days, it waits for a person (no test card produces these after a late charge; payment-api's tests do, with a scripted provider): `payment_late_charge_refunds_needing_attention` on payment-api's `/metrics` counts those. That person settles the refund with the provider, then runs `docker compose exec payment-api /service confirm-refund <order_id>`, which records it and writes the event once; run again, it changes nothing. The event waits in the `order-api` queue for at most 7 days.

order-api consumes that queue. For an order that failed for lack of a payment confirmation it records the refund, its amount and its time, without changing the order's status, so `GET /v1/orders/<order_id>` shows `late_charge_refund`; in the same transaction it writes `labflow.order.late_charge_refunded.v1`, which carries the customer's contact and which email-worker turns into the refund email. An event that arrives while its order is still pending goes back to the queue, and RabbitMQ delivers it again after 1 minute, then 2, 3, 4 and 5, before it sends it to `order-api.dead-letter`; the wait is the queue's policy (RabbitMQ's delayed retry), not a timer in order-api, and a waiting event does not count in the queue's depth: the `waiting` outcome below does. An event for an order order-api does not have, a paid order, an order that failed by a decline, or another amount goes to the dead-letter queue at once, and so does a message order-api cannot read. While order-api's database cannot be reached, the event is held and tried again after 1 to 30 seconds, which uses up none of its deliveries. On order-api's `/metrics`, `order_late_charge_refunds_total` counts what became of each event, and `rabbitmq_consumer_deliveries_total` and `rabbitmq_consumer_holding` what the consumer did with each delivery, under the names email-worker's consumer uses. To watch it, check out with a `pending_late` card and, within 30 seconds, cancel the payment with the `curl` above: `psp-simulator` settles such a charge 30 seconds after it is made and cancels only before that, sooner than order-api's own give-up time can be set. The order fails at its next reconciliation and its customer gets the failure email; within a few minutes the order shows `late_charge_refund` and Mailpit holds the refund email.

A paid order's `order.placed` event reaches email-worker, which sends its confirmation once, through Mailpit, with a link to the order page that carries the access token; the storefront that serves the page arrives in a later change. The failure email for a payment that never settled promises a second one if a charge still appears and is refunded. Open Mailpit to read them. email-worker sends that second email for order-api's `labflow.order.late_charge_refunded.v1`. RabbitMQ's users, queues, bindings and permissions come from [`compose/rabbitmq/definitions.template.json`](compose/rabbitmq/definitions.template.json); `order-api` may only publish `labflow.order.*` events and `payment-api` only `labflow.payment.*`, `order-api` and `email-worker` may each read only their own queue, and none of them can create, bind or delete anything.

While Mailpit or email-worker's database is down, email-worker keeps the message it holds, retries it with backoff up to 30 seconds and reports not ready on its `/readyz`, without using up any of the queue's 5 delivery attempts; it sends once they are back. An email the mail server refuses for good (a 5xx reply, such as a mailbox that does not exist) is recorded and not retried, and later emails for that order are skipped; `email_worker_emails_total{outcome="refused"}` counts them. Mailpit's Chaos settings (in its interface, or `PUT /api/v1/chaos`) make it refuse logins, senders or recipients with a chosen code, to watch either path. A 5xx code refuses real emails for good and marks their contacts undeliverable, so an outage drill uses a 4xx code, and Chaos is reset afterwards (`PUT /api/v1/chaos` with `{}`): it lasts until Mailpit restarts. `rabbitmq_consumer_holding` on email-worker's `/metrics` is 1 while it holds a message through an outage. A message email-worker cannot parse goes to `email-worker.dead-letter` at once.

Checkout does not depend on the broker. While RabbitMQ is down, orders are still taken and their events wait in order-api's outbox table; `outbox_unpublished_events` and `outbox_oldest_unpublished_age_seconds` on order-api's `/metrics` show the backlog, which drains once RabbitMQ is back. Events carry the customer's email and first name, so the relay selects for publishing only events at most 6 days and 23 hours old, and from that age an event, published or not, is due for deletion; deleted unpublished events are counted in `outbox_events_expired_total`. Each published event carries what is left of its 7 days as its message expiration. RabbitMQ expires a message only once it reaches the front of its queue, so a stopped consumer's queue can hold one up to the queue's own 7 days; it then spends up to 7 more in its dead-letter queue, or stays where it is while that queue cannot take it. `outbox_oldest_event_age_seconds` gives early warning: above 6 days, 23 hours and 30 minutes, old rows are not being deleted in time.

`make test` runs every Go module's and every Python package's tests against real PostgreSQL, RabbitMQ and Mailpit in throwaway containers.

## Production Gaps

LabFlow is designed to production standards; only its data and its external systems are simulated. A real shop would also need the following, which the lab deliberately leaves out:

- VAT through the One-Stop Shop, and invoices. Charging German VAT (19 % or 7 %) on every EU sale is valid only while EU distance sales stay at or below EUR 10,000 in both the current and the previous calendar year.
- Erasure and retention of personal data under the GDPR.
- Fulfilment (picking, shipping, tracking) and returns logistics. Refunds assume the goods come back resellable.
- An authenticated back office for the catalogue, prices and stock.
- Customer accounts, 3-D Secure and chargebacks.
- Bounce notifications that a mail provider sends after accepting an email; email-worker handles only refusals during the send.

## License

[MIT](LICENSE)
