package order

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/propagation"
)

const (
	eventSource = "/order-api"
	// TypeOrderPlaced is the CloudEvents type of a paid order (D47, D50).
	TypeOrderPlaced = "labflow.order.placed.v1"
	// TypeOrderPaymentFailed is the CloudEvents type of an order whose
	// payment failed after its customer left the checkout (D50, D51).
	TypeOrderPaymentFailed = "labflow.order.payment_failed.v1"
	// TypeOrderLateChargeRefunded is the CloudEvents type of an order whose
	// cancelled payment was charged after all and refunded; it carries the
	// customer's contact, which payment-api's event of the same fact cannot
	// (D50).
	TypeOrderLateChargeRefunded = "labflow.order.late_charge_refunded.v1"
	// outboxTopic is order-api's topic, the outbox aggregatetype (D48, D62).
	outboxTopic = "orders"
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

type placedCustomer struct {
	Email     string `json:"email"`
	FirstName string `json:"first_name"`
}

type orderPlaced struct {
	OrderID  string         `json:"order_id"`
	Customer placedCustomer `json:"customer"`
	Priced
}

// traceParent returns the W3C trace context of ctx's span, or "" outside one.
func traceParent(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier["traceparent"]
}

// placedEvent builds the order.placed event of a paid order. It carries only
// the personal data email-worker needs (D64): never the address or last name.
func placedEvent(ctx context.Context, o Order) (id string, payload []byte, err error) {
	return envelope(ctx, TypeOrderPlaced, o.ID, orderPlaced{OrderID: o.ID, Priced: o.Priced,
		Customer: placedCustomer{Email: o.Customer.Email, FirstName: o.Customer.FirstName}})
}

// Why an order's payment failed, as order.payment_failed says it.
const (
	reasonDeclined = "declined"  // the card provider refused the charge
	reasonTimedOut = "timed_out" // no outcome came in time; the payment was cancelled
)

type paymentFailed struct {
	OrderID     string         `json:"order_id"`
	Customer    placedCustomer `json:"customer"`
	GrossAmount int64          `json:"gross_amount"`
	Currency    string         `json:"currency"`
	Reason      string         `json:"reason"`
}

// failedEvent builds the order.payment_failed event of an order that failed
// after its customer left the checkout, with the same personal data as
// order.placed and nothing of the provider's.
func failedEvent(ctx context.Context, o Order, reason string) (id string, payload []byte, err error) {
	return envelope(ctx, TypeOrderPaymentFailed, o.ID, paymentFailed{OrderID: o.ID, GrossAmount: o.Priced.Totals.Gross,
		Currency: currency, Reason: reason, Customer: placedCustomer{Email: o.Customer.Email, FirstName: o.Customer.FirstName}})
}

type lateChargeRefundRelayed struct {
	OrderID  string         `json:"order_id"`
	Customer placedCustomer `json:"customer"`
	Amount   int64          `json:"amount"`
	Currency string         `json:"currency"`
}

// lateChargeRefundedEvent builds the order.late_charge_refunded event of an
// order whose late charge was refunded, with the personal data of
// order.placed, so email-worker can tell the customer.
func lateChargeRefundedEvent(ctx context.Context, orderID string, c Customer, amount int64) (id string, payload []byte, err error) {
	return envelope(ctx, TypeOrderLateChargeRefunded, orderID, lateChargeRefundRelayed{OrderID: orderID, Amount: amount,
		Currency: currency, Customer: placedCustomer{Email: c.Email, FirstName: c.FirstName}})
}

// envelope wraps data in the CloudEvents envelope of an event about an order.
func envelope(ctx context.Context, typ, orderID string, data any) (id string, payload []byte, err error) {
	// The W3C trace context of the change (D61); every request runs in a span.
	parent := traceParent(ctx)
	if parent == "" {
		return "", nil, fmt.Errorf("%s needs a traceparent: the change ran outside a span", typ)
	}
	e := event{
		SpecVersion: "1.0", ID: uuid.Must(uuid.NewV7()).String(), Source: eventSource, Type: typ,
		Subject: orderID, Time: time.Now().UTC().Format("2006-01-02T15:04:05.000Z"), DataContentType: "application/json",
		TraceParent: parent, Data: data,
	}
	payload, _ = json.Marshal(e) // cannot fail: plain data
	return e.ID, payload, nil
}
