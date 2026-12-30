package order

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/thiagogenez/labflow/libs/go/logging"
	"github.com/thiagogenez/labflow/libs/go/rabbitmq"
)

// settledOrder returns a maker of orders that were checked out with a
// pending payment and then reconciled against what payment-api reads.
func settledOrder(read func(string) (int, string)) func(*testing.T, *testAPI) string {
	return func(t *testing.T, a *testAPI) string {
		t.Helper()
		id := pendingOrder(t, a)
		a.pay.reading(read)
		a.at(t, id, 15*time.Second)
		if n := a.svc.Reconcile(t.Context()); n != 1 {
			t.Fatalf("%d orders reconciled, want 1", n)
		}
		return id
	}
}

// failedOrder checks out an order whose payment never settles and is found
// cancelled, so it fails with no decline code, and returns its ID.
func failedOrder(t *testing.T, a *testAPI) string {
	t.Helper()
	id := settledOrder(cancelledPayment)(t, a)
	if got := a.status(t, id); got != StatusPaymentFailed {
		t.Fatalf("the order is %s, want payment_failed", got)
	}
	return id
}

// refundedOrder is a failed order whose late charge's refund is recorded.
func refundedOrder(t *testing.T, a *testAPI) string {
	t.Helper()
	id := failedOrder(t, a)
	if err := a.svc.HandleEvent(t.Context(), refundEvent(t, a, id, nil)); err != nil {
		t.Fatal(err)
	}
	return id
}

// aged gives an event a time that long before the test's clock.
func aged(a *testAPI, age time.Duration) func(envelope, data map[string]any) {
	return func(e, _ map[string]any) {
		e["time"] = a.clock.now().Add(-age).UTC().Format("2006-01-02T15:04:05.000Z")
	}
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
		for name, again := range map[string][]byte{"the same event": first, "another event": refundEvent(t, a, id, aged(a, 0))} {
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

func TestLateChargeRefundThatCanNeverApplyIsRejected(t *testing.T) {
	otherAmount := func(_, data map[string]any) { data["amount"] = orderTotal + 1 }
	for _, tt := range []struct {
		name   string
		order  func(*testing.T, *testAPI) string
		change func(envelope, data map[string]any)
	}{
		{"LCO-13 an order order-api does not have", func(*testing.T, *testAPI) string { return uuid.Must(uuid.NewV7()).String() }, nil},
		{"LCO-13 a paid order", settledOrder(payment("succeeded", orderTotal)), nil},
		{"LCO-13 a failed order that has a decline code", settledOrder(failedPayment), nil},
		{"LCO-13 an amount that is not the order's total", failedOrder, otherAmount},
		{"LCO-13 an amount that is not the total of an order still pending", pendingOrder, otherAmount},
		{"LCO-13 an amount that is not the total of an order whose refund is recorded", refundedOrder, otherAmount},
		{"LCO-13 a currency that is not EUR", failedOrder, func(_, data map[string]any) { data["currency"] = "USD" }},
	} {
		t.Run(tt.name+" is rejected at once and nothing is recorded", func(t *testing.T) {
			a := newAPI(t)
			id := tt.order(t, a)
			written := func() int {
				return a.count(t, `SELECT count(*) FROM orders WHERE late_charge_refunded_at IS NOT NULL`) + a.count(t, `SELECT count(*) FROM outbox`)
			}
			before, status := written(), ""
			if a.count(t, `SELECT count(*) FROM orders WHERE id = $1`, id) == 1 {
				status = a.status(t, id)
			}
			err := a.svc.HandleEvent(t.Context(), refundEvent(t, a, id, tt.change))
			if !errors.Is(err, rabbitmq.ErrReject) {
				t.Fatalf("HandleEvent answered %v, want a rejection", err)
			}
			if written() != before || (status != "" && a.status(t, id) != status) {
				t.Fatalf("a rejected event wrote a refund or an event, or changed the order's status from %q", status)
			}
		})
	}
}

func TestLateChargeRefundEventIsCheckedBeforeTheDatabase(t *testing.T) {
	const canonical = "01a2885e-9c1f-7d3a-b4c2-6f0e1d2c3b4a"
	for name, change := range map[string]func(envelope, data map[string]any){
		"another type":                                    func(e, _ map[string]any) { e["type"] = TypeOrderPlaced },
		"no type":                                         func(e, _ map[string]any) { delete(e, "type") },
		"an event ID that is no UUID":                     func(e, _ map[string]any) { e["id"] = "not-a-uuid" },
		"an event ID as a URN":                            func(e, _ map[string]any) { e["id"] = "urn:uuid:" + canonical },
		"an event ID in upper case":                       func(e, _ map[string]any) { e["id"] = strings.ToUpper(canonical) },
		"an event ID without hyphens":                     func(e, _ map[string]any) { e["id"] = strings.ReplaceAll(canonical, "-", "") },
		"an event ID that is a number":                    func(e, _ map[string]any) { e["id"] = 7 },
		"an order ID that is no UUID":                     func(_, d map[string]any) { d["order_id"] = "not-a-uuid" },
		"an order ID in braces":                           func(_, d map[string]any) { d["order_id"] = "{" + canonical + "}" },
		"an order ID of a version order-api never issues": func(_, d map[string]any) { d["order_id"] = uuid.NewString() },
		"no order ID":                                     func(_, d map[string]any) { delete(d, "order_id") },
		"an amount in a string":                           func(_, d map[string]any) { d["amount"] = "13240" },
		"an amount with a fraction":                       func(_, d map[string]any) { d["amount"] = 13240.5 },
		"an amount of zero":                               func(_, d map[string]any) { d["amount"] = 0 },
		"a negative amount":                               func(_, d map[string]any) { d["amount"] = -13240 },
		"an amount above 2^53 - 1":                        func(_, d map[string]any) { d["amount"] = json.RawMessage("9007199254740992") },
		"an amount with an exponent":                      func(_, d map[string]any) { d["amount"] = json.RawMessage("1.324e4") },
		"an amount written 13240.0":                       func(_, d map[string]any) { d["amount"] = json.RawMessage("13240.0") },
		"no amount":                                       func(_, d map[string]any) { delete(d, "amount") },
		"no time":                                         func(e, _ map[string]any) { delete(e, "time") },
		"a time that is no RFC 3339 time":                 func(e, _ map[string]any) { e["time"] = "yesterday" },
		"no data":                                         func(e, _ map[string]any) { delete(e, "data") },
		"a subject that is not the order ID":              func(e, _ map[string]any) { e["subject"] = uuid.Must(uuid.NewV7()).String() },
		"a time with a comma before its fraction":         func(e, _ map[string]any) { e["time"] = time.Now().UTC().Format("2006-01-02T15:04:05") + ",500Z" },
	} {
		t.Run("LCO-14 "+name+" is rejected before the database", func(t *testing.T) {
			a := newAPI(t)
			body := refundEvent(t, a, failedOrder(t, a), change)
			a.pool.Close() // any use of the database now fails, and not as a rejection
			if err := a.svc.HandleEvent(t.Context(), body); !errors.Is(err, rabbitmq.ErrReject) {
				t.Fatalf("HandleEvent answered %v, want a rejection", err)
			}
		})
	}
	t.Run("LCO-14 a body that is not JSON is rejected before the database", func(t *testing.T) {
		a := newAPI(t)
		a.pool.Close()
		if err := a.svc.HandleEvent(t.Context(), []byte("\x00not json")); !errors.Is(err, rabbitmq.ErrReject) {
			t.Fatalf("HandleEvent answered %v, want a rejection", err)
		}
	})
	t.Run("LCO-14 an event ID of another UUID version, in canonical spelling, is taken", func(t *testing.T) {
		a := newAPI(t)
		id := failedOrder(t, a)
		if err := a.svc.HandleEvent(t.Context(), refundEvent(t, a, id, func(e, _ map[string]any) { e["id"] = uuid.NewString() })); err != nil {
			t.Fatalf("HandleEvent: %v", err)
		}
		if amount, _ := a.recordedRefund(t, id); amount == nil {
			t.Fatal("the refund was not recorded")
		}
	})
}

func TestLateChargeRefundEventOlderThanSevenDaysIsSkipped(t *testing.T) {
	const week = 7 * 24 * time.Hour
	t.Run("LCO-15 an event older than 7 days is acknowledged and records nothing", func(t *testing.T) {
		a := newAPI(t)
		id := failedOrder(t, a)
		if err := a.svc.HandleEvent(t.Context(), refundEvent(t, a, id, aged(a, week+time.Minute))); err != nil {
			t.Fatalf("HandleEvent answered %v, want the event acknowledged", err)
		}
		if amount, _ := a.recordedRefund(t, id); amount != nil || len(a.relayed(t, id)) != 0 {
			t.Fatalf("refund recorded: %t, with %d events; want nothing for an expired event", amount != nil, len(a.relayed(t, id)))
		}
	})
	t.Run("LCO-15 an event older than 7 days is skipped as expired whatever else is wrong with it", func(t *testing.T) {
		a := newAPI(t)
		id := failedOrder(t, a)
		before := refunds("expired")
		old := aged(a, week+time.Minute)
		body := refundEvent(t, a, id, func(e, d map[string]any) { old(e, d); d["amount"], e["id"] = "13240", "not-a-uuid" })
		if err := a.svc.HandleEvent(t.Context(), body); err != nil || refunds("expired") != before+1 {
			t.Fatalf("HandleEvent answered %v and expired was counted %v times; want the event acknowledged and counted once", err, refunds("expired")-before)
		}
	})
	t.Run("LCO-15 an event a minute short of 7 days old is still recorded", func(t *testing.T) {
		a := newAPI(t)
		id := failedOrder(t, a)
		if err := a.svc.HandleEvent(t.Context(), refundEvent(t, a, id, aged(a, week-time.Minute))); err != nil {
			t.Fatal(err)
		}
		if amount, _ := a.recordedRefund(t, id); amount == nil {
			t.Fatal("the refund was not recorded")
		}
	})
}

func TestLateChargeRefundForAPendingOrderWaits(t *testing.T) {
	t.Run("LCO-10 an event for an order still pending records nothing and is returned for a later delivery", func(t *testing.T) {
		a := newAPI(t)
		id := pendingOrder(t, a)
		body := refundEvent(t, a, id, nil)
		if err := a.svc.HandleEvent(t.Context(), body); !errors.Is(err, rabbitmq.ErrLater) {
			t.Fatalf("HandleEvent answered %v, want the event returned for later", err)
		}
		if amount, _ := a.recordedRefund(t, id); amount != nil || len(a.relayed(t, id)) != 0 || a.status(t, id) != StatusPendingPayment {
			t.Fatalf("refund recorded: %t, %d events, order %s; want nothing on a pending order", amount != nil, len(a.relayed(t, id)), a.status(t, id))
		}
		// Once the order has failed, the same event is recorded.
		a.pay.reading(cancelledPayment)
		a.at(t, id, 15*time.Second)
		a.svc.Reconcile(t.Context())
		if err := a.svc.HandleEvent(t.Context(), body); err != nil {
			t.Fatalf("HandleEvent after the order failed: %v", err)
		}
		if amount, _ := a.recordedRefund(t, id); amount == nil || len(a.relayed(t, id)) != 1 {
			t.Fatalf("refund recorded: %t, with %d events; want it recorded with 1", amount != nil, len(a.relayed(t, id)))
		}
	})
}

func TestLateChargeRefundThroughAnOutageOrADefect(t *testing.T) {
	answers := []error{rabbitmq.ErrOutage, rabbitmq.ErrReject, rabbitmq.ErrLater}
	t.Run("LCO-16 with the database unreachable the event is to be kept and handled again", func(t *testing.T) {
		a := newAPI(t)
		body := refundEvent(t, a, failedOrder(t, a), nil)
		a.pool.Close()
		if err := a.svc.HandleEvent(t.Context(), body); !errors.Is(err, rabbitmq.ErrOutage) {
			t.Fatalf("HandleEvent answered %v, want an outage", err)
		}
	})
	t.Run("LCO-18 a failure that is not an outage is a failed delivery, and records nothing", func(t *testing.T) {
		a := newAPI(t)
		id := failedOrder(t, a)
		a.exec(t, `ALTER TABLE outbox RENAME TO outbox_away`) // a defect: the statement can never succeed
		err := a.svc.HandleEvent(t.Context(), refundEvent(t, a, id, nil))
		if err == nil || slices.ContainsFunc(answers, func(answer error) bool { return errors.Is(err, answer) }) {
			t.Fatalf("HandleEvent answered %v, want a plain error", err)
		}
		if amount, _ := a.recordedRefund(t, id); amount != nil {
			t.Fatal("the refund is recorded although handling failed")
		}
	})
}

// refunds reads order_late_charge_refunds_total for an outcome.// refunds reads order_late_charge_refunds_total for an outcome.
func refunds(outcome string) float64 {
	return testutil.ToFloat64(lateChargeRefunds.WithLabelValues(outcome))
}

func TestLateChargeRefundsAreCountedAndLogged(t *testing.T) {
	outcomes := []string{"recorded", "duplicate", "waiting", "rejected", "expired"}
	t.Run("LCO-21 every outcome is exported from the start, as 0 before it first happens", func(t *testing.T) {
		lateChargeRefunds.Reset() // as in a process that has handled nothing yet
		newAPI(t)
		if n := testutil.CollectAndCount(lateChargeRefunds); n != len(outcomes) {
			t.Fatalf("order_late_charge_refunds_total exports %d series, want the %d outcomes", n, len(outcomes))
		}
		for _, outcome := range outcomes {
			if got := refunds(outcome); got != 0 {
				t.Errorf("%s starts at %v, want 0", outcome, got)
			}
		}
	})

	// One event of each outcome, in turn, on a service that logs as order-api
	// does.
	a := newAPI(t)
	failed, broken := failedOrder(t, a), failedOrder(t, a)
	pending := pendingOrder(t, a)
	// From here on only the handler logs: the orders exist.
	var logged bytes.Buffer
	a.svc.log = logging.New(&logged, "order-api", slog.LevelInfo)
	recorded := refundEvent(t, a, failed, nil)
	const trace = "4bf92f3577b34da6a3ce929d0e0e4736" // the example's
	for _, step := range []struct {
		outcome string
		body    []byte
	}{
		{"recorded", recorded},
		{"duplicate", recorded},
		{"waiting", refundEvent(t, a, pending, nil)},
		{"rejected", refundEvent(t, a, uuid.Must(uuid.NewV7()).String(), nil)},                       // no such order
		{"rejected", refundEvent(t, a, failed, func(_, d map[string]any) { d["amount"] = "13240" })}, // unreadable amount
		{"expired", refundEvent(t, a, failed, aged(a, 8*24*time.Hour))},
	} {
		before, lines := refunds(step.outcome), strings.Count(logged.String(), "\n")
		_ = a.svc.HandleEvent(t.Context(), step.body) // the answers are other criteria's
		t.Run("LCO-21 an event that is "+step.outcome+" is counted once under that outcome", func(t *testing.T) {
			if got := refunds(step.outcome) - before; got != 1 {
				t.Fatalf("%s counted %v times, want 1", step.outcome, got)
			}
		})
		t.Run("LCO-23 an event that is "+step.outcome+" is logged with its ID, type, subject and trace ID", func(t *testing.T) {
			var event struct{ ID, Type, Subject string }
			if err := json.Unmarshal(step.body, &event); err != nil {
				t.Fatal(err)
			}
			var line struct {
				EventID   string `json:"event_id"`
				EventType string `json:"event_type"`
				Subject   string `json:"subject"`
				TraceID   string `json:"trace_id"`
			}
			added := strings.Split(strings.TrimSpace(logged.String()), "\n")[lines:]
			if len(added) != 1 || json.Unmarshal([]byte(added[0]), &line) != nil ||
				line.EventID != event.ID || line.EventType != event.Type || line.Subject != event.Subject || line.TraceID != trace {
				t.Fatalf("logged %q; want one line with event %s, type %s, subject %s and trace %s", added, event.ID, event.Type, event.Subject, trace)
			}
		})
	}
	// last returns the lines logged since the log had that many.
	last := func(lines int) []string { return strings.Split(strings.TrimSpace(logged.String()), "\n")[lines:] }
	t.Run("LCO-23 an event that could not be recorded for a defect is logged with its ID, type, subject and trace ID", func(t *testing.T) {
		body := refundEvent(t, a, broken, nil)
		a.exec(t, `ALTER TABLE outbox RENAME TO outbox_away`)
		lines := strings.Count(logged.String(), "\n")
		_ = a.svc.HandleEvent(t.Context(), body)
		a.exec(t, `ALTER TABLE outbox_away RENAME TO outbox`)
		var event struct{ ID, Subject string }
		var line struct {
			EventID   string `json:"event_id"`
			EventType string `json:"event_type"`
			Subject   string `json:"subject"`
			TraceID   string `json:"trace_id"`
			Error     string `json:"error"`
		}
		_ = json.Unmarshal(body, &event)
		added := last(lines)
		if len(added) != 1 || json.Unmarshal([]byte(added[0]), &line) != nil || line.EventID != event.ID ||
			line.EventType != TypePaymentLateChargeRefunded || line.Subject != event.Subject || line.TraceID != trace || line.Error == "" {
			t.Fatalf("logged %q; want one line with event %s, its type, subject %s, trace %s and the error", added, event.ID, event.Subject, trace)
		}
	})
	t.Run("LCO-23 no line holds a member other than the event's ID, type and subject, the trace, and what was done", func(t *testing.T) {
		allowed := []string{"time", "level", "msg", "service", "trace_id", "span_id", "event_id", "event_type", "subject", "reason", "relayed_event_id", "error"}
		for _, text := range last(0) {
			var line map[string]any
			if err := json.Unmarshal([]byte(text), &line); err != nil {
				t.Fatalf("%v: %s", err, text)
			}
			for member, value := range line {
				if !slices.Contains(allowed, member) {
					t.Errorf("a line holds %s=%v: %s", member, value, text)
				}
			}
			for _, data := range []any{float64(orderTotal), "13240", "EUR", "ada@example.com", "Ada"} {
				if slices.Contains(slices.Collect(maps.Values(line)), data) {
					t.Errorf("a line holds the value %v: %s", data, text)
				}
			}
		}
	})
	t.Run("LCO-23 a body that is no event is logged once, with a trace ID of its own", func(t *testing.T) {
		lines := strings.Count(logged.String(), "\n")
		_ = a.svc.HandleEvent(t.Context(), []byte("not json"))
		added := last(lines)
		var line struct {
			TraceID string `json:"trace_id"`
		}
		if len(added) != 1 || json.Unmarshal([]byte(added[0]), &line) != nil || len(line.TraceID) != 32 || line.TraceID == trace {
			t.Fatalf("logged %q; want one line with a trace ID of its own", added)
		}
	})
}

func TestLateChargeRefundThroughAnOutageIsLogged(t *testing.T) {
	t.Run("LCO-23 an event kept through an outage is logged with its ID, type, subject and trace ID", func(t *testing.T) {
		a := newAPI(t)
		body := refundEvent(t, a, failedOrder(t, a), nil)
		var logged bytes.Buffer
		a.svc.log = logging.New(&logged, "order-api", slog.LevelInfo)
		a.pool.Close()
		_ = a.svc.HandleEvent(t.Context(), body)
		var event struct{ ID, Subject string }
		var line struct {
			EventID   string `json:"event_id"`
			EventType string `json:"event_type"`
			Subject   string `json:"subject"`
			TraceID   string `json:"trace_id"`
		}
		_ = json.Unmarshal(body, &event)
		added := strings.Split(strings.TrimSpace(logged.String()), "\n")
		if len(added) != 1 || json.Unmarshal([]byte(added[0]), &line) != nil || line.EventID != event.ID ||
			line.EventType != TypePaymentLateChargeRefunded || line.Subject != event.Subject || len(line.TraceID) != 32 {
			t.Fatalf("logged %q; want one line with event %s, its type, subject %s and a trace ID", added, event.ID, event.Subject)
		}
	})
}
