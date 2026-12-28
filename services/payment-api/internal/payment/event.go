package payment

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/propagation"

	"github.com/thiagogenez/labflow/libs/go/outbox"
)

const (
	eventSource = "/payment-api"
	// TypeLateChargeRefunded is the CloudEvents type of a refunded late
	// charge (D47, D50).
	TypeLateChargeRefunded = "labflow.payment.late_charge_refunded.v1"
	// outboxTopic is payment-api's topic, the outbox aggregatetype (D48, D62).
	outboxTopic = "payments"
	// timeFormat is RFC 3339 in UTC with milliseconds.
	timeFormat = "2006-01-02T15:04:05.000Z"
)

// event is a CloudEvents 1.0 envelope in structured JSON mode (D47).
type event struct {
	SpecVersion     string `json:"specversion"`
	ID              string `json:"id"`
	Source          string `json:"source"`
	Type            string `json:"type"`
	Subject         string `json:"subject"`
	Time            string `json:"time"`
	DataContentType string `json:"datacontenttype"`
	TraceParent     string `json:"traceparent"`
	Data            any    `json:"data"`
}

// lateChargeRefunded carries no customer data: payment-api holds none.
type lateChargeRefunded struct {
	OrderID  string `json:"order_id"`
	Amount   int64  `json:"amount"`
	Currency string `json:"currency"`
}

// traceparent returns the W3C trace context of ctx's span, or "" outside one.
func traceparent(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier["traceparent"]
}

// refundedEvent builds the event of a late charge whose refund was confirmed
// at the given time, the envelope's time. Its traceparent is the refund's
// span (D61), a child of the request that cancelled the payment.
func refundedEvent(ctx context.Context, r Refund, at time.Time) (outbox.Event, error) {
	tp := traceparent(ctx)
	if tp == "" {
		return outbox.Event{}, errors.New("payment.late_charge_refunded needs a traceparent: the refund ran outside a span")
	}
	e := event{
		SpecVersion: "1.0", ID: uuid.Must(uuid.NewV7()).String(), Source: eventSource, Type: TypeLateChargeRefunded,
		Subject: r.OrderID, Time: at.UTC().Format(timeFormat), DataContentType: "application/json", TraceParent: tp,
		Data: lateChargeRefunded{OrderID: r.OrderID, Amount: r.Amount, Currency: r.Currency},
	}
	payload, _ := json.Marshal(e) // cannot fail: plain data
	return outbox.Event{ID: e.ID, Topic: outboxTopic, AggregateID: r.OrderID, Type: e.Type, Payload: payload}, nil
}
