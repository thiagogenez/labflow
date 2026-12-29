package order

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"
)

// TypePaymentLateChargeRefunded is the CloudEvents type of payment-api's
// event for a charge made after the payment's cancellation and refunded
// (D50, D51).
const TypePaymentLateChargeRefunded = "labflow.payment.late_charge_refunded.v1"

// lateChargeRefunded is what order-api reads of that event. The amount stays
// raw, so that only a JSON integer is taken for one: a fraction, an exponent
// or a number in a string is never rounded or converted.
type lateChargeRefunded struct {
	ID      string `json:"id"`
	Type    string `json:"type"`
	Subject string `json:"subject"`
	Time    string `json:"time"`
	Data    struct {
		OrderID  string          `json:"order_id"`
		Amount   json.RawMessage `json:"amount"`
		Currency string          `json:"currency"`
	} `json:"data"`
}

// HandleEvent handles one message of order-api's queue: payment-api's event
// for a refunded late charge, which it records on the order.
func (s *Service) HandleEvent(ctx context.Context, body []byte) error {
	var e lateChargeRefunded
	if err := json.Unmarshal(body, &e); err != nil {
		return fmt.Errorf("unreadable event: %w", err)
	}
	amount, err := strconv.ParseInt(string(e.Data.Amount), 10, 64)
	if err != nil {
		return fmt.Errorf("event %s has no whole amount", e.ID)
	}
	refundedAt, err := time.Parse(time.RFC3339, e.Time)
	if err != nil {
		return fmt.Errorf("event %s has no time", e.ID)
	}
	verdict, err := s.store.RecordLateChargeRefund(ctx, e.Data.OrderID, amount, refundedAt)
	if err != nil {
		return err
	}
	if verdict != refundRecorded {
		return fmt.Errorf("the refund of event %s was not recorded", e.ID)
	}
	s.log.InfoContext(ctx, "late charge refund recorded", "event_id", e.ID, "event_type", e.Type, "subject", e.Subject)
	return nil
}
