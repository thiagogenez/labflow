package order

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/thiagogenez/labflow/libs/go/outbox"
	"github.com/thiagogenez/labflow/libs/go/postgres"
	"github.com/thiagogenez/labflow/libs/go/rabbitmq"
)

// TypePaymentLateChargeRefunded is the CloudEvents type of payment-api's
// event for a charge made after the payment's cancellation and refunded
// (D50, D51).
const TypePaymentLateChargeRefunded = "labflow.payment.late_charge_refunded.v1"

// lateChargeRefunded is what order-api reads of that event. The amount stays
// raw, so that only a JSON integer is taken for one: a fraction, an exponent
// or a number in a string is never rounded or converted.
type lateChargeRefunded struct {
	ID          string `json:"id"`
	Type        string `json:"type"`
	Subject     string `json:"subject"`
	Time        string `json:"time"`
	TraceParent string `json:"traceparent"`
	Data        struct {
		OrderID  string          `json:"order_id"`
		Amount   json.RawMessage `json:"amount"`
		Currency string          `json:"currency"`
	} `json:"data"`
}

// lateChargeRefunds counts the events handled, not the refunds recorded: an
// outage or a defect is no outcome, and shows in the consumer's own metrics.
var lateChargeRefunds = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "order_late_charge_refunds_total",
	Help: "Late-charge refund events handled, by outcome: recorded, duplicate (already recorded), waiting (the order is still pending), rejected (can never be applied; dead-lettered) or expired (older than 7 days).",
}, []string{"outcome"})

// The outcomes of a late-charge refund event.
const (
	refundOutcomeRecorded  = "recorded"
	refundOutcomeDuplicate = "duplicate"
	refundOutcomeWaiting   = "waiting"
	refundOutcomeRejected  = "rejected"
	refundOutcomeExpired   = "expired"
)

const (
	// maxEventAge is how long after its time an event is still processed
	// (D64).
	maxEventAge = 7 * 24 * time.Hour
	// maxEventAmount is the largest amount an event may carry: 2^53 - 1, the
	// largest integer every JSON parser reads exactly (RFC 7493).
	maxEventAmount = 1<<53 - 1
)

// check returns the event's amount and time, or why the event can never be
// processed: everything that needs no database to tell. A currency other
// than the shop's is an amount that is not the order's total.
func (e *lateChargeRefunded) check(unreadable error) (amount int64, at time.Time, reason string) {
	if unreadable != nil {
		return 0, time.Time{}, "the message is not a readable event"
	}
	amount, err := strconv.ParseInt(string(e.Data.Amount), 10, 64)
	at, timeErr := time.Parse(time.RFC3339, e.Time)
	switch {
	case e.Type != TypePaymentLateChargeRefunded:
		reason = "order-api handles no event of this type"
	case !canonicalUUID(e.ID):
		reason = "the event ID is not a UUID in its canonical spelling"
	case !canonicalUUIDv7(e.Data.OrderID):
		reason = "the order ID is not one order-api issues"
	case err != nil || amount < 1 || amount > maxEventAmount:
		reason = "the amount is not an integer from 1 to 2^53 - 1"
	case e.Data.Currency != currency:
		reason = "the currency is not the order's"
	case timeErr != nil:
		reason = "the event has no valid time"
	}
	return amount, at, reason
}

// refundFailure turns a failure to record a refund into the consumer's
// answer: an outage when the database could not be reached or could not
// answer now, so the event is kept and handled again, and otherwise the
// error itself, a defect.
func refundFailure(err error) error {
	if notTheDatabases := (eventError{}); !errors.As(err, &notTheDatabases) && postgres.Unavailable(err) {
		return rabbitmq.Outage(err)
	}
	return err
}

// HandleEvent handles one message of order-api's queue: payment-api's event
// for a refunded late charge. It records the refund on the order and writes
// order-api's own event of it, which carries the customer's contact. It runs
// as a child of the event's trace context (D61), so the event it writes
// continues that trace; an event without one starts a trace of its own.
func (s *Service) HandleEvent(ctx context.Context, body []byte) error {
	var e lateChargeRefunded
	unreadable := json.Unmarshal(body, &e)
	ctx, span := tracer.Start(propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": e.TraceParent}),
		"process order-api", trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(
			attribute.String("messaging.system", "rabbitmq"), attribute.String("messaging.operation.type", "process"),
			attribute.String("messaging.message.id", e.ID), attribute.String("cloudevents.event_type", e.Type)))
	defer span.End()
	fields := []any{"event_id", e.ID, "event_type", e.Type, "subject", e.Subject}
	amount, refundedAt, reason := e.check(unreadable)
	if reason != "" {
		lateChargeRefunds.WithLabelValues(refundOutcomeRejected).Inc()
		s.log.WarnContext(ctx, "late charge refund rejected", append(fields, "reason", reason)...)
		return rabbitmq.Reject(reason)
	}
	// Processing ends 7 days after the event's time (D64).
	if s.now().Sub(refundedAt) > maxEventAge {
		lateChargeRefunds.WithLabelValues(refundOutcomeExpired).Inc()
		s.log.WarnContext(ctx, "skipped an event older than 7 days", fields...)
		return nil
	}
	var relayed string
	verdict, err := s.store.RecordLateChargeRefund(ctx, e.Data.OrderID, amount, refundedAt, func(c Customer) (outbox.Event, error) {
		id, payload, err := lateChargeRefundedEvent(ctx, e.Data.OrderID, c, amount)
		relayed = id
		return outbox.Event{ID: id, Topic: outboxTopic, AggregateID: e.Data.OrderID, Type: TypeOrderLateChargeRefunded, Payload: payload}, err
	})
	if err != nil {
		return refundFailure(err)
	}
	switch verdict {
	case refundRecorded:
		lateChargeRefunds.WithLabelValues(refundOutcomeRecorded).Inc()
		s.log.InfoContext(ctx, "late charge refund recorded", append(fields, "relayed_event_id", relayed)...)
		return nil
	case refundDuplicate:
		lateChargeRefunds.WithLabelValues(refundOutcomeDuplicate).Inc()
		s.log.InfoContext(ctx, "late charge refund already recorded", fields...)
		return nil
	case refundPending:
		// The order's failure is not recorded yet: the queue's policy brings
		// the event back, after a minute at first.
		lateChargeRefunds.WithLabelValues(refundOutcomeWaiting).Inc()
		s.log.InfoContext(ctx, "late charge refund waits for its order to fail", fields...)
		return rabbitmq.Later("the order is still pending")
	default: // refundRefused
		const reason = "the refund is not this order's: no such order, one that is paid or failed by a decline, or another amount"
		lateChargeRefunds.WithLabelValues(refundOutcomeRejected).Inc()
		s.log.WarnContext(ctx, "late charge refund rejected", append(fields, "reason", reason)...)
		return rabbitmq.Reject(reason)
	}
}
