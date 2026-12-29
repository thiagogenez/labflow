package order

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/thiagogenez/labflow/libs/go/idempotency"
)

// orderTotal is the total of checkoutBody's order.
const orderTotal = 13240

// pendingOrder checks out an order whose charge stays pending at the
// provider, as payment-api answers 202, and returns its ID.
func pendingOrder(t *testing.T, a *testAPI) string {
	t.Helper()
	a.pay.answer(pendingAtProvider)
	w, out := a.do(t, http.MethodPost, "/v1/orders", uuid.NewString(), "", checkoutBody(nil))
	if w.Code != http.StatusAccepted {
		t.Fatalf("checkout answered %d %v, want 202", w.Code, out)
	}
	return out["order_id"].(string)
}

// at moves the clock to age after the order was created.
func (a *testAPI) at(t *testing.T, orderID string, age time.Duration) {
	t.Helper()
	var created time.Time
	if err := a.pool.QueryRow(context.Background(), `SELECT created_at FROM orders WHERE id = $1`, orderID).Scan(&created); err != nil {
		t.Fatal(err)
	}
	a.clock.set(created.Add(age))
}

func (a *testAPI) status(t *testing.T, orderID string) string {
	t.Helper()
	var status string
	if err := a.pool.QueryRow(context.Background(), `SELECT status FROM orders WHERE id = $1`, orderID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	return status
}

// events returns the payloads of the order's outbox rows of one type.
func (a *testAPI) events(t *testing.T, orderID, typ string) [][]byte {
	t.Helper()
	rows, err := a.pool.Query(context.Background(), `SELECT payload FROM outbox WHERE aggregateid = $1 AND type = $2`, orderID, typ)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var payloads [][]byte
	for rows.Next() {
		var p []byte
		if err := rows.Scan(&p); err != nil {
			t.Fatal(err)
		}
		payloads = append(payloads, p)
	}
	return payloads
}

func TestReconcilerSettlesAPendingOrder(t *testing.T) {
	t.Run("REC-01 reads the payment of a pending order once it is 15 seconds old", func(t *testing.T) {
		a := newAPI(t)
		id := pendingOrder(t, a)
		a.pay.reading(payment("pending", orderTotal))
		a.at(t, id, 14*time.Second)
		if n := a.svc.Reconcile(t.Context()); n != 0 || len(a.pay.readCalls()) != 0 {
			t.Fatalf("at 14 seconds: %d orders reconciled, %d reads; want none", n, len(a.pay.readCalls()))
		}
		a.at(t, id, 15*time.Second)
		if n := a.svc.Reconcile(t.Context()); n != 1 {
			t.Fatalf("at 15 seconds: %d orders reconciled, want 1", n)
		}
		if reads := a.pay.readCalls(); len(reads) != 1 || reads[0] != id {
			t.Fatalf("payment-api saw the reads %v, want one GET /v1/payments/%s", reads, id)
		}
	})

	t.Run("REC-02 reads again after twice the previous wait, never more than 60 seconds apart", func(t *testing.T) {
		a := newAPI(t)
		id := pendingOrder(t, a)
		a.pay.reading(payment("pending", orderTotal))
		// 15 s, then 30 s later, then 60 s, then 60 s again.
		for i, due := range []time.Duration{15 * time.Second, 45 * time.Second, 105 * time.Second, 165 * time.Second} {
			a.at(t, id, due-time.Second)
			if n := a.svc.Reconcile(t.Context()); n != 0 {
				t.Fatalf("one second before read %d, at %v: %d orders reconciled, want none", i+1, due-time.Second, n)
			}
			a.at(t, id, due)
			if n := a.svc.Reconcile(t.Context()); n != 1 || len(a.pay.readCalls()) != i+1 {
				t.Fatalf("read %d, at %v: %d orders reconciled, %d reads in all; want 1 and %d", i+1, due, n, len(a.pay.readCalls()), i+1)
			}
		}
		if got := a.status(t, id); got != StatusPendingPayment {
			t.Errorf("the order is %s, want it still pending_payment", got)
		}
	})

	t.Run("REC-03 marks the order paid and writes one order.placed in the same transaction", func(t *testing.T) {
		a := newAPI(t)
		id := pendingOrder(t, a)
		a.pay.reading(payment("succeeded", orderTotal))
		// With no outbox to write the event to, the order must not become paid.
		a.exec(t, `ALTER TABLE outbox RENAME TO outbox_away`)
		a.at(t, id, 15*time.Second)
		a.svc.Reconcile(t.Context())
		if got := a.status(t, id); got != StatusPendingPayment {
			t.Fatalf("the order is %s although its event could not be written, want pending_payment", got)
		}
		a.exec(t, `ALTER TABLE outbox_away RENAME TO outbox`)
		a.at(t, id, 45*time.Second)
		if n := a.svc.Reconcile(t.Context()); n != 1 {
			t.Fatalf("%d orders reconciled, want 1", n)
		}
		placed := a.events(t, id, TypeOrderPlaced)
		if got := a.status(t, id); got != StatusPaid || len(placed) != 1 {
			t.Fatalf("the order is %s with %d order.placed events, want paid with 1", got, len(placed))
		}
		if err := checkOrderPlaced(placed[0]); err != nil {
			t.Fatalf("%v\n%s", err, placed[0])
		}
		a.at(t, id, 10*time.Minute)
		if n := a.svc.Reconcile(t.Context()); n != 0 || len(a.events(t, id, TypeOrderPlaced)) != 1 {
			t.Errorf("a paid order was reconciled again: %d orders, %d events", n, len(a.events(t, id, TypeOrderPlaced)))
		}
	})

	t.Run("REC-22 the event carries the trace ID of the checkout that created the order", func(t *testing.T) {
		a := newAPI(t)
		a.pay.answer(pendingAtProvider)
		tp := sdktrace.NewTracerProvider()
		t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
		ctx, span := tp.Tracer("test").Start(t.Context(), "storefront")
		r := httptest.NewRequest(http.MethodPost, "/v1/orders", strings.NewReader(checkoutBody(nil))).WithContext(ctx)
		r.Header.Set(idempotency.Header, idempotency.Quote(uuid.NewString()))
		w := httptest.NewRecorder()
		a.h.ServeHTTP(w, r)
		span.End()
		var out map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil || w.Code != http.StatusAccepted {
			t.Fatalf("checkout answered %d %s", w.Code, w.Body)
		}
		id := out["order_id"].(string)

		a.pay.reading(payment("succeeded", orderTotal))
		a.at(t, id, 15*time.Second)
		a.svc.Reconcile(context.Background()) // no span of its own
		placed := a.events(t, id, TypeOrderPlaced)
		if len(placed) != 1 {
			t.Fatalf("%d order.placed events, want 1", len(placed))
		}
		var e struct {
			TraceParent string `json:"traceparent"`
		}
		_ = json.Unmarshal(placed[0], &e)
		if want := span.SpanContext().TraceID().String(); !strings.HasPrefix(e.TraceParent, "00-"+want+"-") {
			t.Errorf("traceparent %q, want the checkout's trace %s", e.TraceParent, want)
		}
	})
}
