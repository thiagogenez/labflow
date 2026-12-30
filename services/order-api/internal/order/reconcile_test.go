package order

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/santhosh-tekuri/jsonschema/v6"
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

// reconcileInOneTransaction reconciles the order at the age first with no
// outbox to write its event to, which must leave it pending, since the
// status and the event are one transaction; then at the age retry with the
// outbox back, which is what the caller checks.
func (a *testAPI) reconcileInOneTransaction(t *testing.T, orderID string, first, retry time.Duration) {
	t.Helper()
	a.exec(t, `ALTER TABLE outbox RENAME TO outbox_away`)
	a.at(t, orderID, first)
	a.svc.Reconcile(t.Context())
	if got := a.status(t, orderID); got != StatusPendingPayment {
		t.Fatalf("the order is %s although its event could not be written, want pending_payment", got)
	}
	a.exec(t, `ALTER TABLE outbox_away RENAME TO outbox`)
	a.at(t, orderID, retry)
	if n := a.svc.Reconcile(t.Context()); n != 1 {
		t.Fatalf("with the outbox back: %d orders reconciled, want 1", n)
	}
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
	payloads, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		t.Fatal(err)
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
		a.reconcileInOneTransaction(t, id, 15*time.Second, 45*time.Second)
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

// reconciled returns how often the reconciler counted an outcome.
func reconciled(outcome string) float64 {
	return testutil.ToFloat64(reconciliations.WithLabelValues(outcome))
}

func TestReconcilerLeavesAnUnsettledOrderPending(t *testing.T) {
	// An answer that is not the order's payment settles nothing.
	for name, read := range map[string]func(string) (int, string){
		"a payment of another amount": payment("succeeded", orderTotal+1),
		"a payment in another currency": func(id string) (int, string) {
			return http.StatusOK, `{"order_id":"` + id + `","status":"succeeded","amount":13240,"currency":"USD"}`
		},
		"a payment of another order": func(string) (int, string) {
			return http.StatusOK, `{"order_id":"0190aa52-7a3c-7e41-9d6b-5d2c3a1b9f00","status":"succeeded","amount":13240,"currency":"EUR"}`
		},
		// A failed or cancelled payment that names an amount or a currency
		// must name the order's: only one cancelled before any charge names none.
		"a failed payment of another amount": func(id string) (int, string) {
			return http.StatusOK, `{"order_id":"` + id + `","status":"failed","amount":1,"currency":"EUR","decline_code":"insufficient_funds"}`
		},
		"a failed payment in another currency": func(id string) (int, string) {
			return http.StatusOK, `{"order_id":"` + id + `","status":"failed","amount":13240,"currency":"USD","decline_code":"insufficient_funds"}`
		},
		"a cancelled payment of another amount": func(id string) (int, string) {
			return http.StatusOK, `{"order_id":"` + id + `","status":"cancelled","amount":1,"currency":"EUR"}`
		},
		"a cancelled payment with a currency and no amount": func(id string) (int, string) {
			return http.StatusOK, `{"order_id":"` + id + `","status":"cancelled","currency":"USD"}`
		},
		// Only absent members mean "cancelled before any charge": a zero, an
		// empty text or a null is an amount or a currency that is not the order's.
		"a cancelled payment with an amount of zero": func(id string) (int, string) {
			return http.StatusOK, `{"order_id":"` + id + `","status":"cancelled","amount":0}`
		},
		"a cancelled payment with an empty currency": func(id string) (int, string) {
			return http.StatusOK, `{"order_id":"` + id + `","status":"cancelled","currency":""}`
		},
		"a cancelled payment with a null amount and currency": func(id string) (int, string) {
			return http.StatusOK, `{"order_id":"` + id + `","status":"cancelled","amount":null,"currency":null}`
		},
	} {
		t.Run("REC-09 leaves the order pending after "+name, func(t *testing.T) {
			a := newAPI(t)
			id := pendingOrder(t, a)
			a.pay.reading(read)
			mismatches := reconciled("mismatch")
			a.at(t, id, 15*time.Second)
			a.svc.Reconcile(t.Context())
			if got, events := a.status(t, id), a.count(t, `SELECT count(*) FROM outbox`); got != StatusPendingPayment || events != 0 {
				t.Fatalf("the order is %s with %d events, want pending_payment with none", got, events)
			}
			if got := reconciled("mismatch") - mismatches; got != 1 {
				t.Errorf("mismatch counted %v times, want 1", got)
			}
		})
	}

	// payment-api gives no usable answer: the order waits for its next read.
	for name, read := range map[string]func(stalled chan struct{}) func(string) (int, string){
		"a server error": func(chan struct{}) func(string) (int, string) {
			return func(string) (int, string) { return http.StatusInternalServerError, `{"status":500}` }
		},
		"a status with no meaning": func(chan struct{}) func(string) (int, string) {
			return func(string) (int, string) { return http.StatusTeapot, `{}` }
		},
		"a body that is not JSON": func(chan struct{}) func(string) (int, string) {
			return func(string) (int, string) { return http.StatusOK, `<html>` }
		},
		"no answer in time": func(stalled chan struct{}) func(string) (int, string) {
			return func(string) (int, string) { <-stalled; return http.StatusOK, `{}` }
		},
	} {
		t.Run("REC-10 leaves the order pending and reads it again after "+name, func(t *testing.T) {
			a := newAPI(t)
			a.svc.payments.client.Timeout = 100 * time.Millisecond
			id := pendingOrder(t, a)
			// Released before the stand-in closes, which waits for its handlers.
			stalled := make(chan struct{})
			t.Cleanup(func() { close(stalled) })
			a.pay.reading(read(stalled))
			a.at(t, id, 15*time.Second)
			a.svc.Reconcile(t.Context())
			if got := a.status(t, id); got != StatusPendingPayment {
				t.Fatalf("the order is %s, want pending_payment", got)
			}
			// The next read is due as after any other: 30 seconds later.
			a.pay.reading(payment("succeeded", orderTotal))
			a.at(t, id, 45*time.Second)
			if n := a.svc.Reconcile(t.Context()); n != 1 || a.status(t, id) != StatusPaid {
				t.Fatalf("at the next due time: %d orders reconciled, order %s; want 1 and paid", n, a.status(t, id))
			}
		})
	}
	t.Run("REC-10 leaves the order pending when payment-api cannot be reached", func(t *testing.T) {
		a := newAPI(t)
		id := pendingOrder(t, a)
		unknown := reconciled("unknown")
		a.svc.payments.base, _ = url.Parse("http://127.0.0.1:1") // nothing listens
		a.at(t, id, 15*time.Second)
		a.svc.Reconcile(t.Context())
		if got := a.status(t, id); got != StatusPendingPayment {
			t.Fatalf("the order is %s, want pending_payment", got)
		}
		if got := reconciled("unknown") - unknown; got != 1 {
			t.Errorf("unknown counted %v times, want 1", got)
		}
	})
}

func TestReconcilerIsCountedAndPendingOrdersAreSeen(t *testing.T) {
	t.Run("OBS-01 counts every reconciliation by outcome, with no order ID among the labels", func(t *testing.T) {
		a := newAPI(t)
		id := pendingOrder(t, a)
		before := map[string]float64{}
		for _, outcome := range []string{"paid", "failed", "pending", "mismatch", "unknown"} {
			before[outcome] = reconciled(outcome)
		}
		a.pay.reading(payment("pending", orderTotal))
		a.at(t, id, 15*time.Second)
		a.svc.Reconcile(t.Context())
		a.pay.reading(payment("succeeded", orderTotal))
		a.at(t, id, 45*time.Second)
		a.svc.Reconcile(t.Context())
		if pending, paid := reconciled("pending")-before["pending"], reconciled("paid")-before["paid"]; pending != 1 || paid != 1 {
			t.Fatalf("pending counted %v times and paid %v, want 1 and 1", pending, paid)
		}
		for _, outcome := range []string{"failed", "mismatch", "unknown"} {
			if got := reconciled(outcome) - before[outcome]; got != 0 {
				t.Errorf("%s counted %v times, want 0", outcome, got)
			}
		}
		// The only label is the outcome: an order ID would make one series
		// per order. A counter with more labels refuses a lookup by this one.
		if _, err := reconciliations.GetMetricWith(prometheus.Labels{"outcome": "paid"}); err != nil {
			t.Errorf("order_payment_reconciliations_total has labels beside outcome: %v", err)
		}
	})

	t.Run("OBS-02 the pending gauges show an order however long it has been reconciled", func(t *testing.T) {
		a := newAPI(t)
		id := pendingOrder(t, a)
		a.pay.reading(payment("pending", orderTotal))
		for _, age := range []time.Duration{15 * time.Second, 45 * time.Second, 105 * time.Second} {
			a.at(t, id, age)
			a.svc.Reconcile(t.Context())
		}
		a.exec(t, `UPDATE orders SET created_at = now() - interval '20 minutes'`)
		ctx, stop := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { NewStore(a.pool).RunPendingGauge(ctx, time.Hour, slog.New(slog.DiscardHandler)); close(done) }()
		deadline := time.Now().Add(5 * time.Second)
		for testutil.ToFloat64(oldestPending) < 20*60 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		stop()
		<-done
		if n, age := testutil.ToFloat64(pendingOrders), testutil.ToFloat64(oldestPending); n != 1 || age < 20*60 {
			t.Errorf("orders_pending_payment %v, oldest age %v s; want 1 and at least 1200", n, age)
		}
	})
}

// failedPayment and cancelledPayment answer a read as payment-api renders a
// declined charge and a cancelled payment; one cancelled before any charge
// was requested has no amount or currency.
func failedPayment(orderID string) (int, string) {
	return http.StatusOK, `{"order_id":"` + orderID + `","status":"failed","amount":13240,"currency":"EUR","decline_code":"insufficient_funds"}`
}

func cancelledPayment(orderID string) (int, string) {
	return http.StatusOK, `{"order_id":"` + orderID + `","status":"cancelled"}`
}

// checkPaymentFailed checks an order.payment_failed against its schema, with
// format assertion, and against the order it is about.
func checkPaymentFailed(payload []byte, orderID, reason string) error {
	return checkOrderEvent(payload, TypeOrderPaymentFailed, orderID, map[string]any{
		"order_id": orderID, "customer": map[string]any{"email": "ada@example.com", "first_name": "Ada"},
		"gross_amount": float64(orderTotal), "currency": "EUR", "reason": reason,
	})
}

// checkOrderEvent checks one of order-api's events against the schema of its
// type, with format assertion, and that it comes from order-api, is about
// the order in its subject too, and carries exactly the data wanted.
func checkOrderEvent(payload []byte, typ, orderID string, want map[string]any) error {
	c := jsonschema.NewCompiler()
	c.AssertFormat()
	schema, err := c.Compile("../../../../contracts/events/" + typ + ".schema.json")
	if err != nil {
		return err
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(payload))
	if err != nil {
		return err
	}
	if err := schema.Validate(doc); err != nil {
		return fmt.Errorf("%s does not match its schema: %w", typ, err)
	}
	var e struct {
		Source  string         `json:"source"`
		Type    string         `json:"type"`
		Subject string         `json:"subject"`
		Data    map[string]any `json:"data"`
	}
	if err := json.Unmarshal(payload, &e); err != nil {
		return err
	}
	if e.Source != "/order-api" || e.Type != typ || e.Subject != orderID || !reflect.DeepEqual(e.Data, want) {
		return fmt.Errorf("event %s %s about %s with data %v; want /order-api %s about %s with data %v",
			e.Source, e.Type, e.Subject, e.Data, typ, orderID, want)
	}
	return nil
}

func TestReconcilerFailsAnOrder(t *testing.T) {
	for _, tt := range []struct {
		name        string
		read        func(string) (int, string)
		reason      string
		declineCode string
	}{
		{"REC-04 a failed payment fails the order with its decline code and writes one payment_failed event, reason declined, in the same transaction",
			failedPayment, "declined", "insufficient_funds"},
		{"REC-05 a cancelled payment fails the order and writes one payment_failed event, reason timed_out, in the same transaction",
			cancelledPayment, "timed_out", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			a := newAPI(t)
			id := pendingOrder(t, a)
			a.pay.reading(tt.read)
			a.reconcileInOneTransaction(t, id, 15*time.Second, 45*time.Second)
			failed := a.events(t, id, TypeOrderPaymentFailed)
			if got := a.status(t, id); got != StatusPaymentFailed || len(failed) != 1 || len(a.events(t, id, TypeOrderPlaced)) != 0 {
				t.Fatalf("the order is %s with %d payment_failed and %d order.placed events; want payment_failed with 1 and 0",
					got, len(failed), len(a.events(t, id, TypeOrderPlaced)))
			}
			if err := checkPaymentFailed(failed[0], id, tt.reason); err != nil {
				t.Fatalf("%v\n%s", err, failed[0])
			}
			if n := a.count(t, `SELECT count(*) FROM orders WHERE id = $1 AND coalesce(decline_code, '') = $2`, id, tt.declineCode); n != 1 {
				t.Errorf("the order's decline code is not %q", tt.declineCode)
			}
			a.at(t, id, 10*time.Minute)
			if n := a.svc.Reconcile(t.Context()); n != 0 || len(a.events(t, id, TypeOrderPaymentFailed)) != 1 {
				t.Errorf("a failed order was reconciled again: %d orders, %d events", n, len(a.events(t, id, TypeOrderPaymentFailed)))
			}
		})
	}

	t.Run("REC-21 a decline answered to the checkout itself fails the order and writes no payment_failed event", func(t *testing.T) {
		a := newAPI(t)
		a.pay.answer(declined)
		w, out := a.do(t, http.MethodPost, "/v1/orders", uuid.NewString(), "", checkoutBody(nil))
		if w.Code != http.StatusPaymentRequired {
			t.Fatalf("checkout answered %d %v, want 402", w.Code, out)
		}
		id := out["order_id"].(string)
		if got := a.status(t, id); got != StatusPaymentFailed || a.count(t, `SELECT count(*) FROM outbox`) != 0 {
			t.Fatalf("the order is %s with %d outbox rows, want payment_failed with none", got, a.count(t, `SELECT count(*) FROM outbox`))
		}
	})
}

func TestPaymentFailedEvent(t *testing.T) {
	t.Run("EVT-01 the event matches its closed schema: order, customer email and first name, total, currency and reason", func(t *testing.T) {
		a := newAPI(t)
		id := pendingOrder(t, a)
		a.pay.reading(failedPayment)
		a.at(t, id, 15*time.Second)
		a.svc.Reconcile(t.Context())
		failed := a.events(t, id, TypeOrderPaymentFailed)
		if len(failed) != 1 {
			t.Fatalf("%d payment_failed events, want 1", len(failed))
		}
		if err := checkPaymentFailed(failed[0], id, "declined"); err != nil {
			t.Fatalf("%v\n%s", err, failed[0])
		}
		// Closed: one more member in data, or a reason outside the two, is refused.
		for name, change := range map[string]func(data map[string]any){
			"a last name":    func(data map[string]any) { data["customer"].(map[string]any)["last_name"] = "Lovelace" },
			"a decline code": func(data map[string]any) { data["decline_code"] = "insufficient_funds" },
			"another reason": func(data map[string]any) { data["reason"] = "refused" },
		} {
			var e map[string]any
			_ = json.Unmarshal(failed[0], &e)
			change(e["data"].(map[string]any))
			changed, _ := json.Marshal(e)
			if err := checkPaymentFailed(changed, id, "declined"); err == nil || !strings.Contains(err.Error(), "does not match its schema") {
				t.Errorf("an event with %s passed the schema: %v", name, err)
			}
		}
	})

	t.Run("EVT-04 neither the card token nor the order access token reaches an event, an outbox row or a log line of the reconciler", func(t *testing.T) {
		a := newAPI(t)
		var logs bytes.Buffer
		a.svc.log = slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
		a.pay.answer(pendingAtProvider)
		tokens := []string{"tok_test"}
		var ids []string
		for range 3 {
			w, out := a.do(t, http.MethodPost, "/v1/orders", uuid.NewString(), "", checkoutBody(nil))
			if w.Code != http.StatusAccepted {
				t.Fatalf("checkout answered %d %v", w.Code, out)
			}
			ids = append(ids, out["order_id"].(string))
			tokens = append(tokens, out["access_token"].(string))
		}
		// One order paid, one failed, one whose read settles nothing.
		a.pay.reading(func(id string) (int, string) {
			switch id {
			case ids[0]:
				return payment("succeeded", orderTotal)(id)
			case ids[1]:
				return failedPayment(id)
			}
			return payment("succeeded", 1)(id)
		})
		a.at(t, ids[2], 15*time.Second)
		if n := a.svc.Reconcile(t.Context()); n != 3 {
			t.Fatalf("%d orders reconciled, want 3", n)
		}
		var rows string
		if err := a.pool.QueryRow(context.Background(), `SELECT coalesce(string_agg(row_to_json(o)::text, ' '), '') FROM outbox o`).Scan(&rows); err != nil {
			t.Fatal(err)
		}
		if a.count(t, `SELECT count(*) FROM outbox`) != 2 || logs.Len() == 0 {
			t.Fatalf("%d outbox rows and %d bytes of log; the test needs 2 rows and some log", a.count(t, `SELECT count(*) FROM outbox`), logs.Len())
		}
		for _, token := range tokens {
			if strings.Contains(rows, token) || strings.Contains(logs.String(), token) {
				t.Errorf("the token %q reached an outbox row or the log", token)
			}
		}
	})
}

func TestReconcilerSendsTheChargeAgain(t *testing.T) {
	t.Run("REC-06 payment-api has no record of a young order: the charge is sent again with the order's token, total and currency, keyed by the order ID", func(t *testing.T) {
		a := newAPI(t)
		id := pendingOrder(t, a) // reads answer 404 unless a test says otherwise
		a.at(t, id, 15*time.Second)
		a.svc.Reconcile(t.Context())
		calls := a.pay.calls()
		if len(calls) != 2 {
			t.Fatalf("payment-api saw %d charge requests, want the checkout's and one more", len(calls))
		}
		want := payRequest{Key: idempotency.Quote(id), OrderID: id, Token: "tok_test", Amount: orderTotal, Currency: "EUR"}
		if calls[1] != want {
			t.Errorf("charge sent again as %+v, want %+v", calls[1], want)
		}
	})

	t.Run("REC-07 a charge sent again that succeeds marks the order paid and writes one order.placed in the same transaction", func(t *testing.T) {
		a := newAPI(t)
		id := pendingOrder(t, a)
		a.pay.answer(paid)
		a.reconcileInOneTransaction(t, id, 15*time.Second, 45*time.Second)
		placed := a.events(t, id, TypeOrderPlaced)
		if got := a.status(t, id); got != StatusPaid || len(placed) != 1 {
			t.Fatalf("the order is %s with %d order.placed events, want paid with 1", got, len(placed))
		}
		if err := checkOrderPlaced(placed[0]); err != nil {
			t.Fatalf("%v\n%s", err, placed[0])
		}
	})

	t.Run("REC-08 a charge sent again that is declined fails the order with the decline code and writes one payment_failed event, reason declined, in the same transaction", func(t *testing.T) {
		a := newAPI(t)
		id := pendingOrder(t, a)
		a.pay.answer(declined)
		a.reconcileInOneTransaction(t, id, 15*time.Second, 45*time.Second)
		failed := a.events(t, id, TypeOrderPaymentFailed)
		if got := a.status(t, id); got != StatusPaymentFailed || len(failed) != 1 {
			t.Fatalf("the order is %s with %d payment_failed events, want payment_failed with 1", got, len(failed))
		}
		if err := checkPaymentFailed(failed[0], id, "declined"); err != nil {
			t.Fatalf("%v\n%s", err, failed[0])
		}
		if n := a.count(t, `SELECT count(*) FROM orders WHERE id = $1 AND decline_code = 'insufficient_funds'`, id); n != 1 {
			t.Error("the order does not hold the decline code")
		}
	})

	// Any answer but a 404 means payment-api knows the order, or may: no charge.
	for name, read := range map[string]func(string) (int, string){
		"a pending payment":       payment("pending", orderTotal),
		"a succeeded payment":     payment("succeeded", orderTotal),
		"a failed payment":        failedPayment,
		"a cancelled payment":     cancelledPayment,
		"another order's payment": payment("succeeded", 1),
		"a server error":          func(string) (int, string) { return http.StatusInternalServerError, `{"status":500}` },
		"a 400":                   func(string) (int, string) { return http.StatusBadRequest, `{"status":400}` },
	} {
		t.Run("REC-17 no charge is sent after "+name+": only a 404 to the read allows one", func(t *testing.T) {
			a := newAPI(t)
			id := pendingOrder(t, a)
			a.pay.reading(read)
			a.at(t, id, 15*time.Second)
			if n := a.svc.Reconcile(t.Context()); n != 1 {
				t.Fatalf("%d orders reconciled, want 1", n)
			}
			if calls := a.pay.calls(); len(calls) != 1 {
				t.Errorf("payment-api saw %d charge requests, want only the checkout's", len(calls))
			}
		})
	}
}

// pendingCancellation answers a cancellation the provider has not confirmed.
func pendingCancellation(orderID string) (int, string) {
	return http.StatusAccepted, `{"order_id":"` + orderID + `","status":"pending","amount":13240,"currency":"EUR"}`
}

// dueAt returns when the order is next due, as an age since its creation.
func (a *testAPI) dueAt(t *testing.T, orderID string) time.Duration {
	t.Helper()
	var seconds float64
	if err := a.pool.QueryRow(context.Background(), `SELECT extract(epoch FROM reconcile_at - created_at)::float8 FROM orders WHERE id = $1`, orderID).Scan(&seconds); err != nil {
		t.Fatal(err)
	}
	return time.Duration(seconds * float64(time.Second)).Round(time.Millisecond)
}

func TestReconcilerGivesUp(t *testing.T) {
	// 1m50s falls 5 seconds after a read: the lease of that read ends at it.
	for _, giveUp := range []time.Duration{15 * time.Minute, 2 * time.Minute, 110 * time.Second} {
		t.Run(fmt.Sprintf("REC-11 at the give-up time of %v the cancellation is asked in place of the read", giveUp), func(t *testing.T) {
			a := newAPI(t)
			a.svc.giveUpAfter = giveUp
			id := pendingOrder(t, a)
			a.pay.reading(payment("pending", orderTotal))
			// Every read before the give-up time; the last of them leaves the
			// order due exactly at it.
			for a.dueAt(t, id) < giveUp {
				a.at(t, id, a.dueAt(t, id))
				if n := a.svc.Reconcile(t.Context()); n != 1 || len(a.pay.cancelCalls()) != 0 {
					t.Fatalf("before the give-up time: %d orders reconciled, %d cancellations asked; want 1 and none", n, len(a.pay.cancelCalls()))
				}
			}
			if due := a.dueAt(t, id); due != giveUp {
				t.Fatalf("after the last read the order is due at %v, want %v", due, giveUp)
			}
			reads := len(a.pay.readCalls())
			a.pay.cancelling(pendingCancellation)
			a.at(t, id, giveUp)
			a.svc.Reconcile(t.Context())
			if cancels := a.pay.cancelCalls(); len(cancels) != 1 || cancels[0] != id || len(a.pay.readCalls()) != reads {
				t.Fatalf("at the give-up time: cancellations %v, %d more reads; want one for %s and no read", cancels, len(a.pay.readCalls())-reads, id)
			}
		})
	}

	// givenUp returns an order at its give-up time whose cancellation
	// payment-api answers as cancel says.
	givenUp := func(t *testing.T, cancel func(string) (int, string)) (*testAPI, string) {
		a := newAPI(t)
		id := pendingOrder(t, a)
		a.pay.cancelling(cancel)
		return a, id
	}

	t.Run("REC-12 a cancelled answer fails the order and writes one payment_failed event, reason timed_out, in the same transaction", func(t *testing.T) {
		a, id := givenUp(t, cancelledPayment)
		a.reconcileInOneTransaction(t, id, 15*time.Minute, 16*time.Minute)
		failed := a.events(t, id, TypeOrderPaymentFailed)
		if got := a.status(t, id); got != StatusPaymentFailed || len(failed) != 1 {
			t.Fatalf("the order is %s with %d payment_failed events, want payment_failed with 1", got, len(failed))
		}
		if err := checkPaymentFailed(failed[0], id, "timed_out"); err != nil {
			t.Fatalf("%v\n%s", err, failed[0])
		}
	})

	t.Run("REC-13 a succeeded answer that matches the order marks it paid and writes one order.placed in the same transaction", func(t *testing.T) {
		a, id := givenUp(t, payment("succeeded", orderTotal))
		a.reconcileInOneTransaction(t, id, 15*time.Minute, 16*time.Minute)
		placed := a.events(t, id, TypeOrderPlaced)
		if got := a.status(t, id); got != StatusPaid || len(placed) != 1 || len(a.events(t, id, TypeOrderPaymentFailed)) != 0 {
			t.Fatalf("the order is %s with %d order.placed events, want paid with 1 and no payment_failed", got, len(placed))
		}
		if err := checkOrderPlaced(placed[0]); err != nil {
			t.Fatalf("%v\n%s", err, placed[0])
		}
	})

	t.Run("REC-14 a failed answer fails the order with the decline code and writes one payment_failed event, reason declined, in the same transaction", func(t *testing.T) {
		a, id := givenUp(t, failedPayment)
		a.reconcileInOneTransaction(t, id, 15*time.Minute, 16*time.Minute)
		failed := a.events(t, id, TypeOrderPaymentFailed)
		if got := a.status(t, id); got != StatusPaymentFailed || len(failed) != 1 {
			t.Fatalf("the order is %s with %d payment_failed events, want payment_failed with 1", got, len(failed))
		}
		if err := checkPaymentFailed(failed[0], id, "declined"); err != nil {
			t.Fatalf("%v\n%s", err, failed[0])
		}
		if n := a.count(t, `SELECT count(*) FROM orders WHERE id = $1 AND decline_code = 'insufficient_funds'`, id); n != 1 {
			t.Error("the order does not hold the decline code")
		}
	})

	t.Run("REC-15 while the cancellation answers 202 pending it is asked again every 60 seconds, with no last attempt", func(t *testing.T) {
		a, id := givenUp(t, pendingCancellation)
		// Two hours of unanswered cancellations, the first at the give-up time.
		for minute := 15; minute <= 135; minute++ {
			age := time.Duration(minute) * time.Minute
			if minute > 15 {
				a.at(t, id, age-time.Second)
				if n := a.svc.Reconcile(t.Context()); n != 0 {
					t.Fatalf("one second before minute %d: %d orders reconciled, want none", minute, n)
				}
			}
			a.at(t, id, age)
			if n := a.svc.Reconcile(t.Context()); n != 1 || len(a.pay.cancelCalls()) != minute-14 {
				t.Fatalf("at minute %d: %d orders reconciled, %d cancellations asked in all; want 1 and %d", minute, n, len(a.pay.cancelCalls()), minute-14)
			}
		}
		if got := a.status(t, id); got != StatusPendingPayment || len(a.pay.readCalls()) != 0 {
			t.Errorf("the order is %s after %d reads, want pending_payment and no read", got, len(a.pay.readCalls()))
		}
	})

	t.Run("REC-16 no charge is sent at or past the give-up time, although payment-api has no record of the order", func(t *testing.T) {
		a, id := givenUp(t, pendingCancellation) // reads answer 404
		a.at(t, id, 15*time.Minute)
		a.svc.Reconcile(t.Context())
		a.at(t, id, 2*time.Hour)
		a.svc.Reconcile(t.Context())
		if calls, cancels := a.pay.calls(), a.pay.cancelCalls(); len(calls) != 1 || len(cancels) != 2 {
			t.Fatalf("payment-api saw %d charge requests and %d cancellations, want only the checkout's charge and 2 cancellations", len(calls), len(cancels))
		}
	})

	t.Run("REC-16 a reconciliation's calls end with its lease, which never passes the give-up time", func(t *testing.T) {
		a := newAPI(t)
		id := pendingOrder(t, a)
		// payment-api holds the read until order-api gives the call up.
		gaveUp := make(chan time.Duration, 1)
		a.pay.reading(func(string) (int, string) { return 0, "" })
		a.pay.stallReads(gaveUp)
		unknown := reconciled("unknown")
		a.at(t, id, 15*time.Minute-300*time.Millisecond) // the lease is the 300 ms left
		started := time.Now()
		a.svc.Reconcile(t.Context())
		if took := time.Since(started); took > 3*time.Second {
			t.Fatalf("the reconciliation took %v, want it ended by its lease of 300 ms", took)
		}
		select {
		case held := <-gaveUp:
			if held > 2*time.Second {
				t.Errorf("order-api waited %v for the read, want about 300 ms", held)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("the read was never given up")
		}
		if calls, got := a.pay.calls(), a.status(t, id); len(calls) != 1 || got != StatusPendingPayment || reconciled("unknown")-unknown != 1 {
			t.Errorf("%d charge requests, order %s, unknown counted %v times; want the checkout's charge only, pending_payment and 1",
				len(calls), got, reconciled("unknown")-unknown)
		}
	})

	t.Run("REC-16 a claim too close to the give-up time to do anything reads nothing and leaves the cancellation due", func(t *testing.T) {
		a := newAPI(t)
		id := pendingOrder(t, a)
		a.pay.reading(payment("succeeded", orderTotal))
		pending, unknown := reconciled("pending"), reconciled("unknown")
		a.at(t, id, 15*time.Minute-50*time.Millisecond) // a lease of 50 ms
		if n := a.svc.Reconcile(t.Context()); n != 1 {
			t.Fatalf("%d orders claimed, want 1", n)
		}
		if reads, got := a.pay.readCalls(), a.status(t, id); len(reads) != 0 || got != StatusPendingPayment || a.dueAt(t, id) != 15*time.Minute {
			t.Fatalf("%d reads, order %s, next due at %v; want no read, pending_payment, due at the give-up time", len(reads), got, a.dueAt(t, id))
		}
		if p, u := reconciled("pending")-pending, reconciled("unknown")-unknown; p != 1 || u != 0 {
			t.Errorf("pending counted %v times and unknown %v, want 1 and 0", p, u)
		}
	})

	t.Run("REC-16 the time a claim spends loading the order counts against its lease", func(t *testing.T) {
		a := newAPI(t)
		id := pendingOrder(t, a)
		a.pay.reading(payment("pending", orderTotal))
		unknown := reconciled("unknown")
		// The order's lines cannot be read while this transaction holds the table.
		held, err := a.pool.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = held.Rollback(context.Background()) }()
		if _, err := held.Exec(t.Context(), `LOCK TABLE order_lines IN ACCESS EXCLUSIVE MODE`); err != nil {
			t.Fatal(err)
		}
		a.at(t, id, 15*time.Minute-300*time.Millisecond) // the lease is the 300 ms left
		done := make(chan int, 1)
		go func() { done <- a.svc.Reconcile(context.Background()) }()
		// The worker gives the order up when its lease ends, with the table
		// still locked: by then another replica may claim the order.
		select {
		case n := <-done:
			if n != 1 {
				t.Fatalf("%d orders claimed, want 1", n)
			}
		case <-time.After(1200 * time.Millisecond): // the database's own lock timeout is 2 seconds
			t.Fatal("the worker still waits for the order's lines long after its lease of 300 ms")
		}
		if err := held.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}
		if reads := a.pay.readCalls(); len(reads) != 0 || reconciled("unknown")-unknown != 1 {
			t.Errorf("after the lease ended: %d reads reached payment-api, unknown counted %v times; want none and 1", len(reads), reconciled("unknown")-unknown)
		}
	})

	t.Run("REC-16 no charge is sent when the give-up time passes while payment-api answers the read with 404", func(t *testing.T) {
		a := newAPI(t)
		id := pendingOrder(t, a)
		a.pay.reading(func(orderID string) (int, string) {
			a.at(t, id, 15*time.Minute) // the answer took until the give-up time
			return http.StatusNotFound, `{"status":404}`
		})
		a.pay.cancelling(pendingCancellation)
		pending := reconciled("pending")
		a.at(t, id, 15*time.Minute-time.Second)
		// The read, which sends no charge; then, the give-up time having
		// come, the cancellation.
		if n := a.svc.Reconcile(t.Context()); n != 2 {
			t.Fatalf("%d reconciliations, want the read and then the cancellation", n)
		}
		if calls, cancels := a.pay.calls(), a.pay.cancelCalls(); len(calls) != 1 || len(cancels) != 1 || a.status(t, id) != StatusPendingPayment {
			t.Fatalf("payment-api saw %d charge requests and %d cancellations, and the order is %s; want only the checkout's charge, 1 cancellation and pending_payment",
				len(calls), len(cancels), a.status(t, id))
		}
		if got := reconciled("pending") - pending; got != 2 {
			t.Errorf("pending counted %v times, want 2", got)
		}
	})
}

// forget drops the stored answer of a checkout, as when its 24 hours have
// passed, so a retry with the same key reaches the handler again.
func (a *testAPI) forget(t *testing.T, key string) {
	t.Helper()
	if _, err := a.pool.Exec(context.Background(), `DELETE FROM idempotency_keys WHERE key = $1`, key); err != nil {
		t.Fatal(err)
	}
}

func TestReconcilerSettlesEachOrderOnce(t *testing.T) {
	t.Run("REC-18 two replicas reconciling the same orders give each one status change and one event", func(t *testing.T) {
		a := newAPI(t)
		const orders = 24
		ids := make([]string, orders)
		for i := range ids {
			ids[i] = pendingOrder(t, a)
		}
		a.pay.reading(payment("succeeded", orderTotal))
		// A second replica: its own service and store on the same database.
		log := slog.New(slog.DiscardHandler)
		replica := NewService(NewStore(a.pool), a.svc.payments, a.svc.quotes, a.svc.rates, 15*time.Minute, log)
		replica.now = a.clock.now
		a.at(t, ids[orders-1], 15*time.Second)
		var wg sync.WaitGroup
		worked := make([]int, 2)
		for i, svc := range []*Service{a.svc, replica} {
			wg.Go(func() { worked[i] = svc.Reconcile(t.Context()) })
		}
		wg.Wait()
		if worked[0]+worked[1] != orders || len(a.pay.readCalls()) != orders {
			t.Fatalf("the replicas worked on %d and %d orders with %d reads; want %d orders in all, each read once", worked[0], worked[1], len(a.pay.readCalls()), orders)
		}
		for _, id := range ids {
			if got, events := a.status(t, id), a.count(t, `SELECT count(*) FROM outbox WHERE aggregateid = $1`, id); got != StatusPaid || events != 1 {
				t.Errorf("order %s is %s with %d events, want paid with 1", id, got, events)
			}
		}
	})

	// A checkout retry and the reconciler both find the order pending, each
	// with its answer from payment-api in hand; then one settles the order
	// before the other tries.
	for _, tt := range []struct {
		name            string
		respond         func(payRequest) (int, string)
		read            func(string) (int, string)
		reconcilerFirst bool
		wantStatus      string
		wantPlaced      int
		wantFailed      int
	}{
		{"REC-19 both find the order paid, the reconciler writes first: one order.placed",
			paid, payment("succeeded", orderTotal), true, StatusPaid, 1, 0},
		{"REC-19 both find the order paid, the checkout retry writes first: one order.placed",
			paid, payment("succeeded", orderTotal), false, StatusPaid, 1, 0},
		{"REC-19 both find the payment failed, the reconciler writes first: one payment_failed",
			declined, failedPayment, true, StatusPaymentFailed, 0, 1},
		{"REC-19 both find the payment failed, the checkout's own 402 writes first: no event",
			declined, failedPayment, false, StatusPaymentFailed, 0, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			a := newAPI(t)
			key := uuid.NewString()
			a.pay.answer(pendingAtProvider)
			w, out := a.do(t, http.MethodPost, "/v1/orders", key, "", checkoutBody(nil))
			if w.Code != http.StatusAccepted {
				t.Fatalf("checkout answered %d %v", w.Code, out)
			}
			id := out["order_id"].(string)
			a.forget(t, key)
			// payment-api holds each answer until the test lets it go.
			arrived := make(chan string, 2)
			letRead, letCharge := make(chan struct{}), make(chan struct{})
			a.pay.reading(func(orderID string) (int, string) {
				arrived <- "read"
				<-letRead
				return tt.read(orderID)
			})
			a.pay.answer(func(req payRequest) (int, string) {
				arrived <- "charge"
				<-letCharge
				return tt.respond(req)
			})
			a.at(t, id, 15*time.Second)
			var wg sync.WaitGroup
			wg.Go(func() { a.svc.Reconcile(context.Background()) })
			wg.Go(func() { a.do(t, http.MethodPost, "/v1/orders", key, "", checkoutBody(nil)) })
			for range 2 { // both have loaded the order as pending
				select {
				case <-arrived:
				case <-time.After(10 * time.Second):
					close(letRead)
					close(letCharge)
					t.Fatal("the reconciler and the checkout retry did not both reach payment-api")
				}
			}
			first, second := letCharge, letRead
			if tt.reconcilerFirst {
				first, second = letRead, letCharge
			}
			close(first)
			for deadline := time.Now().Add(5 * time.Second); a.status(t, id) == StatusPendingPayment; time.Sleep(5 * time.Millisecond) {
				if time.Now().After(deadline) {
					close(second)
					t.Fatal("the first settler did not settle the order")
				}
			}
			close(second)
			wg.Wait()
			placed, failed := len(a.events(t, id, TypeOrderPlaced)), len(a.events(t, id, TypeOrderPaymentFailed))
			if got := a.status(t, id); got != tt.wantStatus || placed != tt.wantPlaced || failed != tt.wantFailed {
				t.Errorf("the order is %s with %d order.placed and %d payment_failed events; want %s with %d and %d",
					got, placed, failed, tt.wantStatus, tt.wantPlaced, tt.wantFailed)
			}
		})
	}

	t.Run("REC-20 a settled order gets no second event, whatever payment-api says later", func(t *testing.T) {
		a := newAPI(t)
		paidID, failedID := pendingOrder(t, a), pendingOrder(t, a)
		a.pay.reading(func(id string) (int, string) {
			if id == paidID {
				return payment("succeeded", orderTotal)(id)
			}
			return cancelledPayment(id)
		})
		a.at(t, failedID, 15*time.Second)
		a.svc.Reconcile(t.Context())
		// payment-api now says the opposite about both.
		a.pay.reading(func(id string) (int, string) {
			if id == paidID {
				return failedPayment(id)
			}
			return payment("succeeded", orderTotal)(id)
		})
		reads := len(a.pay.readCalls())
		for _, age := range []time.Duration{time.Minute, 15 * time.Minute, time.Hour} {
			a.at(t, failedID, age)
			a.svc.Reconcile(t.Context())
		}
		if len(a.pay.readCalls()) != reads || len(a.pay.cancelCalls()) != 0 {
			t.Errorf("settled orders were reconciled again: %d reads and %d cancellations more", len(a.pay.readCalls())-reads, len(a.pay.cancelCalls()))
		}
		for id, want := range map[string]string{paidID: TypeOrderPlaced, failedID: TypeOrderPaymentFailed} {
			if total, own := a.count(t, `SELECT count(*) FROM outbox WHERE aggregateid = $1`, id), len(a.events(t, id, want)); total != 1 || own != 1 {
				t.Errorf("order %s has %d events, %d of them %s; want that one only", id, total, own, want)
			}
		}
	})

	t.Run("REC-23 a worker waiting for a database connection when shutdown begins claims nothing", func(t *testing.T) {
		a := newAPI(t)
		id := pendingOrder(t, a)
		a.pay.reading(payment("succeeded", orderTotal))
		a.at(t, id, 15*time.Second)
		// Every connection is taken, so the workers wait for one.
		var taken []*pgxpool.Conn
		for range a.pool.Config().MaxConns {
			conn, err := a.pool.Acquire(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			taken = append(taken, conn)
		}
		ctx, shutDown := context.WithCancel(t.Context())
		done := make(chan int, 1)
		go func() { done <- a.svc.Reconcile(ctx) }()
		time.Sleep(100 * time.Millisecond) // the workers are waiting
		shutDown()
		time.Sleep(100 * time.Millisecond)
		for _, conn := range taken {
			conn.Release()
		}
		select {
		case n := <-done:
			if n != 0 {
				t.Errorf("%d orders claimed after shutdown began, want none", n)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the reconciler did not return")
		}
		if reads, got := a.pay.readCalls(), a.status(t, id); len(reads) != 0 || got != StatusPendingPayment {
			t.Errorf("after shutdown began: %d reads, the order is %s; want none and pending_payment", len(reads), got)
		}
	})

	t.Run("REC-23 after shutdown begins the reconciler starts nothing and returns once the call in progress has ended", func(t *testing.T) {
		a := newAPI(t)
		inProgress, later := pendingOrder(t, a), pendingOrder(t, a)
		a.exec(t, `UPDATE orders SET reconcile_at = reconcile_at + interval '1 hour' WHERE id = '`+later+`'`)
		reading, release := make(chan struct{}), make(chan struct{})
		t.Cleanup(func() {
			select {
			case <-release:
			default:
				close(release)
			}
		})
		a.pay.reading(func(id string) (int, string) {
			close(reading)
			<-release
			return payment("succeeded", orderTotal)(id)
		})
		a.at(t, inProgress, 15*time.Second)
		ctx, shutDown := context.WithCancel(t.Context())
		returned := make(chan struct{})
		go func() { a.svc.RunReconciler(ctx, 5*time.Millisecond); close(returned) }()
		<-reading
		shutDown()
		a.at(t, later, 2*time.Hour) // the other order is due now
		select {
		case <-returned:
			t.Fatal("the reconciler returned while a reconciliation was in progress")
		case <-time.After(100 * time.Millisecond): // twenty poll intervals
		}
		close(release)
		select {
		case <-returned:
		case <-time.After(5 * time.Second):
			t.Fatal("the reconciler did not return after its call ended")
		}
		if got := a.status(t, inProgress); got != StatusPaid {
			t.Errorf("the order in progress is %s, want it settled as paid", got)
		}
		if reads, got := a.pay.readCalls(), a.status(t, later); len(reads) != 1 || got != StatusPendingPayment {
			t.Errorf("after shutdown began: %d reads, the other order is %s; want 1 read and pending_payment", len(reads), got)
		}
	})
}

func TestCheckoutRetryOfAnOrderPastItsGiveUpTime(t *testing.T) {
	// retry sends the order's checkout again after its stored answer is
	// gone, so the request reaches the handler.
	retry := func(t *testing.T, a *testAPI, key string) (int, map[string]any) {
		t.Helper()
		a.forget(t, key)
		w, out := a.do(t, http.MethodPost, "/v1/orders", key, "", checkoutBody(nil))
		return w.Code, out
	}
	leftPending := func(t *testing.T, a *testAPI) (key, id string) {
		t.Helper()
		key = uuid.NewString()
		a.pay.answer(pendingAtProvider)
		w, out := a.do(t, http.MethodPost, "/v1/orders", key, "", checkoutBody(nil))
		if w.Code != http.StatusAccepted {
			t.Fatalf("checkout answered %d %v", w.Code, out)
		}
		return key, out["order_id"].(string)
	}

	t.Run("REC-25 a checkout retry of an order pending at or past the give-up time sends no charge and answers 202 pending", func(t *testing.T) {
		a := newAPI(t)
		key, id := leftPending(t, a)
		a.pay.answer(paid) // a charge now would succeed
		a.at(t, id, 15*time.Minute-time.Second)
		if code, _ := retry(t, a, key); code != http.StatusCreated || len(a.pay.calls()) != 2 {
			t.Fatalf("one second before the give-up time the retry answered %d after %d charge requests, want 201 after 2", code, len(a.pay.calls()))
		}
		key, id = leftPending(t, a)
		a.pay.answer(paid)
		for _, age := range []time.Duration{15 * time.Minute, time.Hour} {
			a.at(t, id, age)
			code, out := retry(t, a, key)
			if code != http.StatusAccepted || out["status"] != StatusPendingPayment || len(a.pay.calls()) != 3 {
				t.Fatalf("at %v the retry answered %d %v after %d charge requests in all; want 202 pending and no new charge", age, code, out["status"], len(a.pay.calls()))
			}
		}
	})

	t.Run("REC-25 a checkout retry's charge is given up when the give-up time comes", func(t *testing.T) {
		a := newAPI(t)
		key, id := leftPending(t, a)
		waited := make(chan time.Duration, 1)
		a.pay.mu.Lock()
		a.pay.heldCharges = waited // payment-api holds the charge request
		a.pay.mu.Unlock()
		a.at(t, id, 15*time.Minute-300*time.Millisecond)
		started := time.Now()
		code, out := retry(t, a, key)
		if took := time.Since(started); took > 3*time.Second {
			t.Fatalf("the retry took %v, want its charge given up at the give-up time, 300 ms away", took)
		}
		select {
		case held := <-waited:
			if held > 2*time.Second {
				t.Errorf("order-api waited %v for the charge, want about 300 ms", held)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("the charge was never given up")
		}
		if code != http.StatusAccepted || out["status"] != StatusPendingPayment || a.status(t, id) != StatusPendingPayment {
			t.Errorf("the retry answered %d %v and the order is %s; want 202 pending", code, out["status"], a.status(t, id))
		}
	})

	t.Run("REC-26 a checkout retry of an order that failed without a decline answers 402 payment_not_confirmed, not a decline", func(t *testing.T) {
		a := newAPI(t)
		key, id := leftPending(t, a)
		a.pay.reading(cancelledPayment)
		a.at(t, id, 15*time.Second)
		a.svc.Reconcile(t.Context())
		code, out := retry(t, a, key)
		if code != http.StatusPaymentRequired || out["code"] != "payment_not_confirmed" || out["order_id"] != id ||
			out["detail"] != "the payment was not confirmed in time and the order was cancelled" {
			t.Fatalf("the retry answered %d %v; want 402 payment_not_confirmed for the order", code, out)
		}
		if _, has := out["decline_code"]; has || len(a.pay.calls()) != 1 {
			t.Errorf("the answer has a decline code (%t) or a charge was sent (%d requests in all)", has, len(a.pay.calls()))
		}
	})

	t.Run("REC-26 a checkout retry of an order the provider declined still answers 402 payment_declined with the code", func(t *testing.T) {
		a := newAPI(t)
		key, id := leftPending(t, a)
		a.pay.reading(failedPayment)
		a.at(t, id, 15*time.Second)
		a.svc.Reconcile(t.Context())
		code, out := retry(t, a, key)
		if code != http.StatusPaymentRequired || out["code"] != "payment_declined" || out["decline_code"] != "insufficient_funds" || out["order_id"] != id {
			t.Fatalf("the retry answered %d %v; want 402 payment_declined with insufficient_funds", code, out)
		}
	})
}
