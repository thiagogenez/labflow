package order

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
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
	ID, Type, Subject, Time, TraceParent string
	OrderID, Currency                    string
	Amount                               json.RawMessage
}

// readEvent reads the members order-api uses, each by its exact name and on
// its own: one of another JSON type reads as empty and fails its own check,
// without hiding the event's type and time, which the age check needs, and a
// member that differs only in letter case is an unknown one, ignored. It
// reports false for a body that is not a JSON object.
func readEvent(body []byte) (e lateChargeRefunded, readable bool) {
	var envelope, data map[string]json.RawMessage
	if json.Unmarshal(body, &envelope) != nil {
		return e, false
	}
	_ = json.Unmarshal(envelope["data"], &data) // no data: every member of it reads as empty
	text := func(members map[string]json.RawMessage, name string) (s string) {
		_ = json.Unmarshal(members[name], &s) // not a string: empty
		return s
	}
	return lateChargeRefunded{
		ID: text(envelope, "id"), Type: text(envelope, "type"), Subject: text(envelope, "subject"),
		Time: text(envelope, "time"), TraceParent: text(envelope, "traceparent"),
		OrderID: text(data, "order_id"), Currency: text(data, "currency"), Amount: data["amount"],
	}, true
}

// lateChargeRefunds counts the events handled, not the refunds recorded: an
// outage or a defect is no outcome, and shows in the consumer's own metrics.
var lateChargeRefunds = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "order_late_charge_refunds_total",
	Help: "Late-charge refund events handled, by outcome: recorded, duplicate (already recorded), waiting (the order is still pending), rejected (can never be applied; dead-lettered) or expired (older than 7 days).",
}, []string{"outcome"})

// The outcomes of a late-charge refund event; the store returns the first
// four.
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

// maxLogged bounds what of an unchecked event's ID, type and subject reaches
// a log line or a span: a canonical UUID has 36 characters and an event type
// under 100, and anything longer is not one. The cut never leaves half a
// character, which a trace exporter would refuse with its whole batch.
const maxLogged = 100

func clip(s string) string { return strings.ToValidUTF8(s[:min(len(s), maxLogged)], "") }

// readable returns the event's time, or why the message can never be
// processed: it is no event order-api reads, or it has no time to tell its
// age by.
func (e *lateChargeRefunded) readable(isEvent bool) (at time.Time, reason string) {
	at, err := time.Parse(time.RFC3339, e.Time)
	switch {
	case !isEvent:
		reason = "the message is not a readable event"
	case e.Type != TypePaymentLateChargeRefunded:
		reason = "order-api handles no event of this type"
	case err != nil:
		reason = "the event has no valid time"
	}
	return at, reason
}

// refund returns the event's amount, or why its refund can never be
// recorded: everything that needs no database to tell. A currency other
// than the shop's is an amount that is not the order's total.
func (e *lateChargeRefunded) refund() (amount int64, reason string) {
	amount, err := strconv.ParseInt(string(e.Amount), 10, 64)
	switch {
	case !canonicalUUID(e.ID):
		reason = "the event ID is not a UUID in its canonical spelling"
	case !canonicalUUIDv7(e.OrderID):
		reason = "the order ID is not one order-api issues"
	case e.Subject != e.OrderID:
		reason = "the subject is not the order ID"
	case err != nil || amount < 1 || amount > maxEventAmount:
		reason = "the amount is not an integer from 1 to 2^53 - 1"
	case e.Currency != currency:
		reason = "the currency is not the order's"
	}
	return amount, reason
}

// HandleEvent handles one message of order-api's queue: payment-api's event
// for a refunded late charge. It records the refund on the order and writes
// order-api's own event of it, which carries the customer's contact. It runs
// as a child of the event's trace context (D61), so the event it writes
// continues that trace and every line it logs carries the trace ID; an event
// without one starts a trace of its own. Every outcome is counted once; a
// failure is no outcome, and is logged with the event's identity before the
// consumer holds the message or counts a failed delivery.
func (s *Service) HandleEvent(ctx context.Context, body []byte) error {
	e, isEvent := readEvent(body)
	ctx, span := tracer.Start(propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": e.TraceParent}),
		"process order-api", trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(
			attribute.String("messaging.system", "rabbitmq"), attribute.String("messaging.operation.type", "process"),
			attribute.String("messaging.message.id", clip(e.ID)), attribute.String("cloudevents.event_type", clip(e.Type))))
	defer span.End()
	fields := []any{"event_id", clip(e.ID), "event_type", clip(e.Type), "subject", clip(e.Subject)}
	reject := func(reason string) error {
		lateChargeRefunds.WithLabelValues(refundOutcomeRejected).Inc()
		s.log.WarnContext(ctx, "late charge refund rejected", append(fields, "reason", reason)...)
		return rabbitmq.Reject(reason)
	}
	refundedAt, reason := e.readable(isEvent)
	if reason != "" {
		return reject(reason)
	}
	// Processing ends 7 days after the event's time (D64), whatever else is
	// wrong with the event: a rejection would keep it 7 more days.
	if s.now().Sub(refundedAt) > maxEventAge {
		lateChargeRefunds.WithLabelValues(refundOutcomeExpired).Inc()
		s.log.WarnContext(ctx, "skipped an event older than 7 days", fields...)
		return nil
	}
	amount, reason := e.refund()
	if reason != "" {
		return reject(reason)
	}
	var relayed string
	var unbuilt error // the event builder's failure is not the database's
	outcome, err := s.store.RecordLateChargeRefund(ctx, e.OrderID, amount, refundedAt, func(c Customer) (outbox.Event, error) {
		id, payload, err := lateChargeRefundedEvent(ctx, e.OrderID, c, amount)
		relayed, unbuilt = id, err
		return outbox.Event{ID: id, Topic: outboxTopic, AggregateID: e.OrderID, Type: TypeOrderLateChargeRefunded, Payload: payload}, err
	})
	if err != nil {
		span.SetStatus(codes.Error, "late charge refund not recorded")
		if unbuilt == nil && postgres.Unavailable(err) {
			// The database could not be reached or could not answer now: the
			// event is kept and handled again.
			s.log.WarnContext(ctx, "late charge refund not recorded: the database is unavailable", append(fields, "error", err)...)
			return rabbitmq.Outage(err)
		}
		s.log.ErrorContext(ctx, "late charge refund not recorded", append(fields, "error", err)...)
		return err
	}
	if outcome == refundOutcomeRejected {
		return reject("the refund is not this order's: no such order, one that is paid or failed by a decline, or another amount")
	}
	lateChargeRefunds.WithLabelValues(outcome).Inc()
	switch outcome {
	case refundOutcomeRecorded:
		s.log.InfoContext(ctx, "late charge refund recorded", append(fields, "relayed_event_id", relayed)...)
	case refundOutcomeDuplicate:
		s.log.InfoContext(ctx, "late charge refund already recorded", fields...)
	case refundOutcomeWaiting:
		// The order's failure is not recorded yet: the queue's policy brings
		// the event back, after a minute at first.
		s.log.InfoContext(ctx, "late charge refund waits for its order to fail", fields...)
		return rabbitmq.Later("the order is still pending")
	}
	return nil
}
