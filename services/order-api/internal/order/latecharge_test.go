package order

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

// failedOrder checks out an order whose payment never settles and is found
// cancelled, so it fails with no decline code, and returns its ID.
func failedOrder(t *testing.T, a *testAPI) string {
	t.Helper()
	id := pendingOrder(t, a)
	a.pay.reading(cancelledPayment)
	a.at(t, id, 15*time.Second)
	if n := a.svc.Reconcile(t.Context()); n != 1 || a.status(t, id) != StatusPaymentFailed {
		t.Fatalf("%d orders reconciled and the order is %s, want 1 and payment_failed", n, a.status(t, id))
	}
	return id
}

// refundEvent is payment-api's late_charge_refunded event, from the
// contract's example, for an order: a fresh ID, the order's total, and a
// time one hour before the test's clock, unless change says otherwise.
func refundEvent(t *testing.T, a *testAPI, orderID string, change func(envelope, data map[string]any)) []byte {
	t.Helper()
	example, err := os.ReadFile("../../../../contracts/events/examples/labflow.payment.late_charge_refunded.v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var e map[string]any
	if err := json.Unmarshal(example, &e); err != nil {
		t.Fatal(err)
	}
	e["id"], e["subject"] = uuid.Must(uuid.NewV7()).String(), orderID
	e["time"] = refundTime(a).Format("2006-01-02T15:04:05.000Z")
	data := e["data"].(map[string]any)
	data["order_id"], data["amount"] = orderID, orderTotal
	if change != nil {
		change(e, data)
	}
	body, _ := json.Marshal(e)
	return body
}

// refundTime is the time refundEvent gives its event, to the millisecond.
func refundTime(a *testAPI) time.Time {
	return a.clock.now().Add(-time.Hour).UTC().Truncate(time.Millisecond)
}

// recordedRefund returns the refund recorded on the order, if any.
func (a *testAPI) recordedRefund(t *testing.T, orderID string) (amount *int64, at *time.Time) {
	t.Helper()
	if err := a.pool.QueryRow(context.Background(), `SELECT late_charge_refund_amount, late_charge_refunded_at
		FROM orders WHERE id = $1`, orderID).Scan(&amount, &at); err != nil {
		t.Fatal(err)
	}
	return amount, at
}

// view reads the order as its owner sees it.
func (a *testAPI) view(t *testing.T, orderID string) map[string]any {
	t.Helper()
	w, out := a.do(t, http.MethodGet, "/v1/orders/"+orderID, "", "Bearer "+a.tokens.Issue(orderID), "")
	if w.Code != http.StatusOK {
		t.Fatalf("GET order answered %d %v", w.Code, out)
	}
	return out
}

func TestLateChargeRefundIsRecordedAndShown(t *testing.T) {
	a := newAPI(t)
	id := failedOrder(t, a)
	want := refundTime(a)
	t.Run("LCO-06 an order without a refund has no late_charge_refund member", func(t *testing.T) {
		if refund, shown := a.view(t, id)["late_charge_refund"]; shown {
			t.Fatalf("the order shows late_charge_refund %v before any refund", refund)
		}
	})
	if err := a.svc.HandleEvent(t.Context(), refundEvent(t, a, id, nil)); err != nil {
		t.Fatalf("HandleEvent: %v", err)
	}
	t.Run("LCO-02 a refund event for a failed order of that total records the amount and the event's time", func(t *testing.T) {
		amount, at := a.recordedRefund(t, id)
		if amount == nil || at == nil || *amount != orderTotal || !at.Equal(want) {
			t.Fatalf("recorded %v at %v, want %d at %s", amount, at, orderTotal, want)
		}
	})
	t.Run("LCO-04 recording the refund leaves the order payment_failed", func(t *testing.T) {
		if got := a.status(t, id); got != StatusPaymentFailed {
			t.Fatalf("the order is %s, want payment_failed", got)
		}
	})
	t.Run("LCO-05 the order view shows late_charge_refund with the amount, EUR and the time in RFC 3339 UTC", func(t *testing.T) {
		got := a.view(t, id)["late_charge_refund"]
		shown := map[string]any{"amount": float64(orderTotal), "currency": "EUR", "refunded_at": want.Format(time.RFC3339)}
		if !reflect.DeepEqual(got, shown) {
			t.Fatalf("late_charge_refund is %v, want %v", got, shown)
		}
	})
}

func TestLateChargeRefundIsRecordedOnlyOnItsOrder(t *testing.T) {
	for _, tt := range []struct {
		name   string
		order  func(*testing.T, *testAPI) string
		change func(envelope, data map[string]any)
	}{
		{"LCO-02 nothing is recorded on an order still pending", pendingOrder, nil},
		{"LCO-02 nothing is recorded on a paid order", func(t *testing.T, a *testAPI) string {
			id := pendingOrder(t, a)
			a.pay.reading(payment("succeeded", orderTotal))
			a.at(t, id, 15*time.Second)
			a.svc.Reconcile(t.Context())
			return id
		}, nil},
		{"LCO-02 nothing is recorded on an order that failed by a decline", func(t *testing.T, a *testAPI) string {
			id := pendingOrder(t, a)
			a.pay.reading(failedPayment)
			a.at(t, id, 15*time.Second)
			a.svc.Reconcile(t.Context())
			return id
		}, nil},
		{"LCO-02 nothing is recorded when the amount is not the order's total", failedOrder,
			func(_, data map[string]any) { data["amount"] = orderTotal - 1 }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			a := newAPI(t)
			id := tt.order(t, a)
			status := a.status(t, id)
			_ = a.svc.HandleEvent(t.Context(), refundEvent(t, a, id, tt.change)) // its answer is another criterion's
			if amount, at := a.recordedRefund(t, id); amount != nil || at != nil || a.status(t, id) != status {
				t.Fatalf("recorded %v at %v on an order now %s, was %s; want nothing recorded", amount, at, a.status(t, id), status)
			}
		})
	}
}

// relayed returns the order's order.late_charge_refunded events in the
// outbox.
func (a *testAPI) relayed(t *testing.T, orderID string) [][]byte {
	t.Helper()
	return a.events(t, orderID, TypeOrderLateChargeRefunded)
}

func TestLateChargeRefundIsRelayedOnce(t *testing.T) {
	t.Run("LCO-03 a recorded refund writes one order.late_charge_refunded with the customer's contact, in the same transaction", func(t *testing.T) {
		a := newAPI(t)
		id := failedOrder(t, a)
		body := refundEvent(t, a, id, nil)
		// With no outbox to write the event to, the refund is not recorded
		// either: the two are one transaction.
		a.exec(t, `ALTER TABLE outbox RENAME TO outbox_away`)
		if err := a.svc.HandleEvent(t.Context(), body); err == nil {
			t.Fatal("HandleEvent succeeded although the event could not be written")
		}
		if amount, at := a.recordedRefund(t, id); amount != nil || at != nil {
			t.Fatalf("the refund is recorded (%v at %v) although its event could not be written", amount, at)
		}
		a.exec(t, `ALTER TABLE outbox_away RENAME TO outbox`)
		if err := a.svc.HandleEvent(t.Context(), body); err != nil {
			t.Fatalf("HandleEvent with the outbox back: %v", err)
		}
		events := a.relayed(t, id)
		if amount, _ := a.recordedRefund(t, id); amount == nil || len(events) != 1 {
			t.Fatalf("refund recorded: %t, with %d events; want it recorded with 1", amount != nil, len(events))
		}
		err := checkOrderEvent(events[0], TypeOrderLateChargeRefunded, id, map[string]any{
			"order_id": id, "customer": map[string]any{"email": "ada@example.com", "first_name": "Ada"},
			"amount": float64(orderTotal), "currency": "EUR",
		})
		if err != nil {
			t.Fatalf("%v\n%s", err, events[0])
		}
	})

	t.Run("LCO-17 the event written continues the trace of the payment event", func(t *testing.T) {
		a := newAPI(t)
		id := failedOrder(t, a)
		const trace, parent = "4bf92f3577b34da6a3ce929d0e0e4736", "7a085853722dc6d2"
		body := refundEvent(t, a, id, func(e, _ map[string]any) { e["traceparent"] = "00-" + trace + "-" + parent + "-01" })
		if err := a.svc.HandleEvent(t.Context(), body); err != nil {
			t.Fatal(err)
		}
		var written struct {
			TraceParent string `json:"traceparent"`
		}
		if err := json.Unmarshal(a.relayed(t, id)[0], &written); err != nil {
			t.Fatal(err)
		}
		parts := strings.Split(written.TraceParent, "-")
		if len(parts) != 4 || parts[1] != trace || parts[2] == parent {
			t.Fatalf("the event's traceparent is %q, want trace %s and a span of its own", written.TraceParent, trace)
		}
	})

	t.Run("LCO-07 the refund arriving again, under the same event ID or another, changes nothing and writes no event", func(t *testing.T) {
		a := newAPI(t)
		id := failedOrder(t, a)
		first := refundEvent(t, a, id, nil)
		if err := a.svc.HandleEvent(t.Context(), first); err != nil {
			t.Fatal(err)
		}
		amount, at := a.recordedRefund(t, id)
		later := func(e, _ map[string]any) { e["time"] = a.clock.now().UTC().Format("2006-01-02T15:04:05.000Z") }
		for name, again := range map[string][]byte{"the same event": first, "another event": refundEvent(t, a, id, later)} {
			if err := a.svc.HandleEvent(t.Context(), again); err != nil {
				t.Errorf("%s again: %v, want it acknowledged", name, err)
			}
		}
		amountNow, atNow := a.recordedRefund(t, id)
		if *amountNow != *amount || !atNow.Equal(*at) || len(a.relayed(t, id)) != 1 || a.status(t, id) != StatusPaymentFailed {
			t.Fatalf("after two repeats: %d at %s with %d events on an order %s; want %d at %s, 1 event, payment_failed",
				*amountNow, atNow, len(a.relayed(t, id)), a.status(t, id), *amount, at)
		}
	})

	t.Run("LCO-08 replicas handling the same event at once record one refund and write one event", func(t *testing.T) {
		a := newAPI(t)
		id := failedOrder(t, a)
		body := refundEvent(t, a, id, nil)
		const replicas = 8
		start := make(chan struct{})
		errs := make(chan error, replicas)
		for range replicas {
			go func() {
				<-start
				errs <- a.svc.HandleEvent(context.Background(), body)
			}()
		}
		close(start)
		for range replicas {
			if err := <-errs; err != nil {
				t.Errorf("a replica answered %v, want every one to acknowledge", err)
			}
		}
		if amount, _ := a.recordedRefund(t, id); amount == nil || len(a.relayed(t, id)) != 1 {
			t.Fatalf("refund recorded: %t, with %d events; want one refund and 1 event", amount != nil, len(a.relayed(t, id)))
		}
	})
}
