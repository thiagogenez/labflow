package payment

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/thiagogenez/labflow/libs/go/idempotency"
)

// lateAmount is what the tests' late charge took from the customer.
const lateAmount = 13240

func refundAnswer(status string) string {
	return fmt.Sprintf(`{"id":"re_1","object":"refund","charge":"ch_1","amount":%d,"currency":"EUR","status":%q}`, lateAmount, status)
}

// The fake provider's answers about the refund re_1 of the charge ch_1.
var (
	succeededCharge = respond(http.StatusOK, `{"id":"ch_1","status":"succeeded"}`)
	refunded        = respond(http.StatusCreated, refundAnswer("succeeded"))
	refundPending   = respond(http.StatusCreated, refundAnswer("pending"))
	refundRefused   = respond(http.StatusPaymentRequired, `{"code":"refund_failed","failure_code":"expired_or_canceled_card","refund":"re_1"}`)
)

// cancelled returns an order whose payment, of lateAmount with the charge
// ch_1, the provider cancelled.
func cancelled(t *testing.T, e env) string {
	t.Helper()
	id := orderID()
	e.provider.script(pendingCharge, nil)
	e.pay(t, id, lateAmount)
	e.provider.on(routeCancel, canceledCharge)
	if code, out := e.cancel(t, id); code != http.StatusOK || out["status"] != StatusCancelled {
		t.Fatalf("cancel answered %d %v, want 200 cancelled", code, out)
	}
	return id
}

// lateCharge returns an order whose cancelled payment the provider reported
// as charged a minute later: its refund is due.
func lateCharge(t *testing.T, e env) string {
	t.Helper()
	id := cancelled(t, e)
	e.clock.advance(time.Minute)
	e.provider.on(routeGet, succeededCharge)
	if n := e.svc.WatchCancelled(t.Context()); n != 1 {
		t.Fatalf("WatchCancelled read %d charges, want 1", n)
	}
	return id
}

// refund returns the stored state of the order's refund.
func (e env) refund(t *testing.T, id string) (status, failureCode string, attempts int) {
	t.Helper()
	if err := e.pool.QueryRow(context.Background(), `SELECT status, coalesce(failure_code, ''), attempts
		FROM late_charge_refunds WHERE order_id = $1`, id).Scan(&status, &failureCode, &attempts); err != nil {
		t.Fatal(err)
	}
	return status, failureCode, attempts
}

func (e env) events(t *testing.T) int {
	t.Helper()
	return e.count(t, `SELECT count(*) FROM outbox`)
}

// A cancelled payment's charge is read a minute after the cancellation, then
// after twice as long each time, an hour at most, and for the last time when
// 24 hours have passed.
func TestCancelledChargeIsReadForADay(t *testing.T) {
	e := newEnv(t)
	cancelled(t, e)
	e.provider.on(routeGet, canceledCharge)
	start := e.clock.now()
	counted := testutil.ToFloat64(lateCheckReads.WithLabelValues(readStillCancelled))
	// Minutes after the cancellation at which a read is due.
	due := []int{1, 3, 7, 15, 31, 63}
	for m := 123; m < 24*60; m += 60 {
		due = append(due, m)
	}
	due = append(due, 24*60)
	for _, m := range due {
		at := start.Add(time.Duration(m) * time.Minute)
		e.clock.set(at.Add(-time.Second))
		if n := e.svc.WatchCancelled(t.Context()); n != 0 {
			t.Fatalf("%d charges read a second before minute %d", n, m)
		}
		e.clock.set(at)
		if n := e.svc.WatchCancelled(t.Context()); n != 1 {
			t.Fatalf("%d charges read at minute %d, want 1", n, m)
		}
	}
	for _, later := range []time.Duration{time.Second, time.Hour, 48 * time.Hour} {
		e.clock.advance(later)
		if n := e.svc.WatchCancelled(t.Context()); n != 0 {
			t.Fatalf("the charge was read again %v after its last read, past 24 hours", later)
		}
	}
	if got := e.provider.calls(routeGet); got != len(due) {
		t.Errorf("%d reads of the charge, want %d", got, len(due))
	}
	if got := testutil.ToFloat64(lateCheckReads.WithLabelValues(readStillCancelled)) - counted; got != float64(len(due)) {
		t.Errorf(`payment_cancelled_charge_reads_total{outcome="still_cancelled"} grew by %v, want %d`, got, len(due))
	}
	if n := e.count(t, `SELECT count(*) FROM payments WHERE status = 'cancelled' AND late_check_at IS NULL`); n != 1 {
		t.Error("the payment is still due for a read, or no longer cancelled")
	}
	if n := e.events(t) + e.count(t, `SELECT count(*) FROM late_charge_refunds`); n != 0 {
		t.Errorf("%d events and refunds for a charge that stayed cancelled, want none", n)
	}
}

func TestWatchDetectsALateCharge(t *testing.T) {
	e := newEnv(t)
	id := cancelled(t, e)
	detected := testutil.ToFloat64(lateCharges)
	failed := testutil.ToFloat64(lateCheckReads.WithLabelValues(readFailed))
	late := testutil.ToFloat64(lateCheckReads.WithLabelValues(readLateSuccess))

	// An unreadable charge is read again at its next turn, not at once.
	e.clock.advance(time.Minute)
	e.provider.on(routeGet, serverError)
	if first, again := e.svc.WatchCancelled(t.Context()), e.svc.WatchCancelled(t.Context()); first != 1 || again != 0 {
		t.Fatalf("read %d then %d charges, want 1 then 0", first, again)
	}
	if n := e.count(t, `SELECT count(*) FROM late_charge_refunds`); n != 0 {
		t.Fatalf("%d refunds after an unreadable charge", n)
	}

	e.clock.advance(2 * time.Minute)
	e.provider.on(routeGet, succeededCharge)
	if n := e.svc.WatchCancelled(t.Context()); n != 1 {
		t.Fatalf("read %d charges, want 1", n)
	}
	if n := e.count(t, `SELECT count(*) FROM late_charge_refunds WHERE order_id = $1 AND status = 'requested' AND amount = $2
		AND next_attempt_at = $3`, id, lateAmount, e.clock.now()); n != 1 {
		t.Fatal("no refund of the full amount is due now")
	}
	if got := testutil.ToFloat64(lateCharges) - detected; got != 1 {
		t.Errorf("payment_late_charges_total grew by %v, want 1", got)
	}
	if f, l := testutil.ToFloat64(lateCheckReads.WithLabelValues(readFailed))-failed, testutil.ToFloat64(lateCheckReads.WithLabelValues(readLateSuccess))-late; f != 1 || l != 1 {
		t.Errorf("payment_cancelled_charge_reads_total grew by %v failed and %v late_success, want 1 of each", f, l)
	}
	if got := e.status(t, id); got != StatusCancelled {
		t.Errorf("public status %q after a late charge, want cancelled", got)
	}
	// The charge is not read again, and reading it has refunded nothing yet.
	e.clock.advance(24 * time.Hour)
	if n := e.svc.WatchCancelled(t.Context()); n != 0 || e.provider.calls(routeRefund) != 0 || e.events(t) != 0 {
		t.Errorf("after the detection: %d reads, %d refund requests, %d events", n, e.provider.calls(routeRefund), e.events(t))
	}
}

func TestLateChargeRefund(t *testing.T) {
	// step lets time pass, then works the refunds due.
	type step struct {
		after        time.Duration
		refund, read answer
		wantStatus   string
		// wantCalls is how many requests about the refund the provider has had so far.
		wantCalls int
	}
	unanswered := []answer{serverError, delayed(200*time.Millisecond, refunded), respond(http.StatusConflict, `{}`)}
	tests := []struct {
		name         string
		steps        []step
		wantFailure  string
		wantAttempts int
		wantOutcomes map[string]float64
	}{
		{name: "confirmed at once",
			steps:        []step{{refund: refunded, wantStatus: RefundConfirmed, wantCalls: 1}},
			wantOutcomes: map[string]float64{RefundConfirmed: 1}},
		{name: "pending, then confirmed",
			steps: []step{
				{refund: refundPending, wantStatus: RefundPending, wantCalls: 1},
				{after: time.Minute - time.Second, read: respond(http.StatusOK, refundAnswer("succeeded")), wantStatus: RefundPending, wantCalls: 1},
				{after: time.Second, read: respond(http.StatusOK, refundAnswer("pending")), wantStatus: RefundPending, wantCalls: 2},
				{after: time.Minute, read: serverError, wantStatus: RefundPending, wantCalls: 3},
				{after: time.Minute, read: respond(http.StatusOK, `{"id":"re_other","charge":"ch_1","amount":13240,"currency":"EUR","status":"succeeded"}`), wantStatus: RefundPending, wantCalls: 4},
				{after: time.Minute, read: respond(http.StatusOK, refundAnswer("succeeded")), wantStatus: RefundConfirmed, wantCalls: 5},
			},
			wantOutcomes: map[string]float64{RefundPending: 1, RefundConfirmed: 1}},
		{name: "pending, then failed",
			steps: []step{
				{refund: refundPending, wantStatus: RefundPending, wantCalls: 1},
				{after: time.Minute, read: respond(http.StatusOK, `{"id":"re_1","charge":"ch_1","amount":13240,"currency":"EUR","status":"failed","failure_code":"expired_or_canceled_card"}`),
					wantStatus: RefundNeedsAttention, wantCalls: 2},
			},
			wantFailure: "expired_or_canceled_card", wantOutcomes: map[string]float64{RefundPending: 1, RefundNeedsAttention: 1}},
		{name: "refused",
			steps:       []step{{refund: refundRefused, wantStatus: RefundNeedsAttention, wantCalls: 1}},
			wantFailure: "expired_or_canceled_card", wantOutcomes: map[string]float64{RefundNeedsAttention: 1}},
		{name: "request rejected",
			steps:       []step{{refund: respond(http.StatusBadRequest, `{"code":"refund_exceeds_charge"}`), wantStatus: RefundNeedsAttention, wantCalls: 1}},
			wantFailure: "refund_exceeds_charge", wantOutcomes: map[string]float64{RefundNeedsAttention: 1}},
		{name: "three unanswered attempts",
			steps: []step{
				{refund: unanswered[0], wantStatus: RefundRequested, wantCalls: 1},
				{after: 10*time.Minute - time.Second, refund: refunded, wantStatus: RefundRequested, wantCalls: 1},
				{after: time.Second, refund: unanswered[1], wantStatus: RefundRequested, wantCalls: 2},
				{after: 10 * time.Minute, refund: unanswered[2], wantStatus: RefundNeedsAttention, wantCalls: 3},
			},
			wantAttempts: 3, wantOutcomes: map[string]float64{RefundNeedsAttention: 1}},
		{name: "unanswered twice, then confirmed",
			steps: []step{
				{refund: unanswered[1], wantStatus: RefundRequested, wantCalls: 1},
				{after: 10 * time.Minute, refund: unanswered[0], wantStatus: RefundRequested, wantCalls: 2},
				{after: 10 * time.Minute, refund: refunded, wantStatus: RefundConfirmed, wantCalls: 3},
			},
			wantAttempts: 2, wantOutcomes: map[string]float64{RefundConfirmed: 1}},
		{name: "an answer about another amount settles nothing",
			steps: []step{{refund: respond(http.StatusCreated, `{"id":"re_1","charge":"ch_1","amount":1,"currency":"EUR","status":"succeeded"}`),
				wantStatus: RefundRequested, wantCalls: 1}},
			wantAttempts: 1},
		{name: "a refusal without a usable reason settles nothing",
			steps: []step{{refund: respond(http.StatusPaymentRequired, `{"code":"refund_failed","failure_code":"MARKER FROM UPSTREAM","refund":"re_1"}`),
				wantStatus: RefundRequested, wantCalls: 1}},
			wantAttempts: 1},
		{name: "a refusal whose document does not decode settles nothing",
			steps: []step{{refund: respond(http.StatusBadRequest, `{"code":"refund_exceeds_charge","failure_code":7}`),
				wantStatus: RefundRequested, wantCalls: 1}},
			wantAttempts: 1},
		{name: "a refund whose ID has other characters settles nothing",
			steps: []step{{refund: respond(http.StatusCreated, `{"id":"re 1","charge":"ch_1","amount":13240,"currency":"EUR","status":"succeeded"}`),
				wantStatus: RefundRequested, wantCalls: 1}},
			wantAttempts: 1},
		{name: "a refused refund whose ID has other characters settles nothing",
			steps: []step{{refund: respond(http.StatusPaymentRequired, `{"code":"refund_failed","failure_code":"expired_or_canceled_card","refund":"re 1"}`),
				wantStatus: RefundRequested, wantCalls: 1}},
			wantAttempts: 1},
		// The provider said the charge succeeded, then that it cannot be
		// refunded: nothing more to ask under the refund's one key.
		{name: "not refundable",
			steps:       []step{{refund: respond(http.StatusBadRequest, `{"code":"charge_not_refundable"}`), wantStatus: RefundNeedsAttention, wantCalls: 1}},
			wantFailure: "charge_not_refundable", wantOutcomes: map[string]float64{RefundNeedsAttention: 1}},
	}
	outcomes := []string{RefundConfirmed, RefundPending, RefundNeedsAttention}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newEnv(t)
			id := lateCharge(t, e)
			before := map[string]float64{}
			for _, o := range outcomes {
				before[o] = testutil.ToFloat64(lateChargeRefunds.WithLabelValues(o))
			}
			status := ""
			for i, st := range tt.steps {
				e.clock.advance(st.after)
				e.provider.on(routeRefund, st.refund)
				e.provider.on(routeGetRefund, st.read)
				e.svc.RefundLateCharges(t.Context())
				status, _, _ = e.refund(t, id)
				calls := e.provider.calls(routeRefund) + e.provider.calls(routeGetRefund)
				if status != st.wantStatus || calls != st.wantCalls {
					t.Fatalf("step %d: refund %s after %d provider calls, want %s after %d", i+1, status, calls, st.wantStatus, st.wantCalls)
				}
				// The event exists exactly when the provider has confirmed the refund.
				wantEvents := 0
				if status == RefundConfirmed {
					wantEvents = 1
				}
				if got := e.events(t); got != wantEvents {
					t.Fatalf("step %d: %d events while the refund is %s, want %d", i+1, got, status, wantEvents)
				}
			}
			status, failure, attempts := e.refund(t, id)
			if failure != tt.wantFailure || attempts != tt.wantAttempts {
				t.Errorf("failure code %q after %d unanswered attempts, want %q after %d", failure, attempts, tt.wantFailure, tt.wantAttempts)
			}
			// Every request for the refund carries its one key.
			for _, key := range e.provider.refundKeysSeen() {
				if key != idempotency.Quote("refund-"+id) {
					t.Errorf("refund requested with the key %s, want refund-%s", key, id)
				}
			}
			for _, o := range outcomes {
				if got := testutil.ToFloat64(lateChargeRefunds.WithLabelValues(o)) - before[o]; got != tt.wantOutcomes[o] {
					t.Errorf("payment_late_charge_refunds_total{outcome=%q} grew by %v, want %v", o, got, tt.wantOutcomes[o])
				}
			}
			if got := e.status(t, id); got != StatusCancelled {
				t.Errorf("public status %q, want cancelled", got)
			}
			if status == RefundRequested || status == RefundPending {
				return
			}
			// A settled refund is never asked about again.
			calls := e.provider.calls(routeRefund) + e.provider.calls(routeGetRefund)
			e.provider.on(routeRefund, refunded)
			e.provider.on(routeGetRefund, respond(http.StatusOK, refundAnswer("succeeded")))
			e.clock.advance(24 * time.Hour)
			if n := e.svc.RefundLateCharges(t.Context()); n != 0 || e.provider.calls(routeRefund)+e.provider.calls(routeGetRefund) != calls {
				t.Errorf("a %s refund was worked on again", status)
			}
			if got := e.events(t); (got == 1) != (status == RefundConfirmed) {
				t.Errorf("%d events for a %s refund", got, status)
			}
		})
	}
}

// Two replicas working at once read a late charge and ask for its refund
// once: the claims keep them apart.
func TestReplicasRefundALateChargeOnce(t *testing.T) {
	e := newEnv(t)
	cancelled(t, e)
	e.clock.advance(time.Minute)
	e.provider.on(routeGet, delayed(20*time.Millisecond, succeededCharge))
	e.provider.on(routeRefund, delayed(20*time.Millisecond, refunded))
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			<-start
			e.svc.WatchCancelled(t.Context())
			e.svc.RefundLateCharges(t.Context())
		})
	}
	close(start)
	wg.Wait()
	if reads, refunds, events := e.provider.calls(routeGet), e.provider.calls(routeRefund), e.events(t); reads != 1 || refunds != 1 || events != 1 {
		t.Errorf("%d reads, %d refund requests, %d events; want 1 of each", reads, refunds, events)
	}
}

// Two replicas that both hold a step, as when one outlives its claim, still
// refund once and write one event: the provider sees one idempotency key,
// and the database lets one of them record the late charge and one the
// confirmation.
func TestStepHeldByTwoReplicasWritesOneRefundAndOneEvent(t *testing.T) {
	e := newEnv(t)
	id := cancelled(t, e)
	e.clock.advance(time.Minute)
	e.provider.on(routeGet, succeededCharge)
	e.provider.on(routeRefund, refunded)
	detected := testutil.ToFloat64(lateCharges)
	confirmed := testutil.ToFloat64(lateChargeRefunds.WithLabelValues(RefundConfirmed))
	twice := func(step func()) {
		var wg sync.WaitGroup
		for range 2 {
			wg.Go(step)
		}
		wg.Wait()
	}

	p, ok, err := e.svc.store.ClaimLateCheck(t.Context(), e.clock.now())
	if err != nil || !ok {
		t.Fatalf("ClaimLateCheck = %t, %v", ok, err)
	}
	twice(func() { e.svc.checkLate(t.Context(), p) })
	if n := e.count(t, `SELECT count(*) FROM late_charge_refunds`); n != 1 || testutil.ToFloat64(lateCharges)-detected != 1 {
		t.Fatalf("%d refunds, %v late charges counted; want 1 of each", n, testutil.ToFloat64(lateCharges)-detected)
	}

	r, ok, err := e.svc.store.ClaimRefund(t.Context(), e.clock.now())
	if err != nil || !ok {
		t.Fatalf("ClaimRefund = %t, %v", ok, err)
	}
	twice(func() { e.svc.refund(t.Context(), r) })
	want := idempotency.Quote("refund-" + id)
	if keys := e.provider.refundKeysSeen(); len(keys) != 2 || keys[0] != want || keys[1] != want {
		t.Errorf("refund requested with the keys %v, want %s twice", keys, want)
	}
	if got := e.events(t); got != 1 {
		t.Errorf("%d events for one late charge, want 1", got)
	}
	if got := testutil.ToFloat64(lateChargeRefunds.WithLabelValues(RefundConfirmed)) - confirmed; got != 1 {
		t.Errorf("confirmed refunds counted %v times, want 1", got)
	}
}

// A crash between the provider's answer and the commit leaves the refund
// due; the step is repeated with the same key, which the provider answers
// alike, and writes the one event.
func TestRefundRepeatedAfterALostCommitWritesOneEvent(t *testing.T) {
	e := newEnv(t)
	id := lateCharge(t, e)
	e.provider.on(routeRefund, refunded)
	e.exec(t, `CREATE FUNCTION fail_insert() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected'; END $$;
		CREATE TRIGGER fail_outbox BEFORE INSERT ON outbox FOR EACH ROW EXECUTE FUNCTION fail_insert()`)
	e.svc.RefundLateCharges(t.Context())
	if status, _, attempts := e.refund(t, id); status != RefundRequested || attempts != 0 || e.events(t) != 0 {
		t.Fatalf("after the lost commit: refund %s, %d unanswered attempts, %d events; want it requested with none", status, attempts, e.events(t))
	}
	e.exec(t, `DROP TRIGGER fail_outbox ON outbox`)
	if n := e.svc.RefundLateCharges(t.Context()); n != 0 {
		t.Fatalf("the refund was worked on again at once, inside its claim")
	}
	e.clock.advance(10 * time.Minute)
	e.svc.RefundLateCharges(t.Context())
	if status, _, _ := e.refund(t, id); status != RefundConfirmed || e.events(t) != 1 {
		t.Fatalf("after the repeat: refund %s, %d events; want it confirmed with 1", status, e.events(t))
	}
	want := idempotency.Quote("refund-" + id)
	if keys := e.provider.refundKeysSeen(); len(keys) != 2 || keys[0] != want || keys[1] != want {
		t.Errorf("refund requested with the keys %v, want %s twice", keys, want)
	}
}

// checkLateChargeRefunded checks a payment.late_charge_refunded against its
// schema, with format assertion, and the equalities the schema cannot
// express (AGENTS.md).
func checkLateChargeRefunded(payload []byte) error {
	c := jsonschema.NewCompiler()
	c.AssertFormat()
	schema, err := c.Compile("../../../../contracts/events/labflow.payment.late_charge_refunded.v1.schema.json")
	if err != nil {
		return err
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(payload))
	if err != nil {
		return err
	}
	if err := schema.Validate(doc); err != nil {
		return fmt.Errorf("payment.late_charge_refunded does not match its schema: %w", err)
	}
	var e struct {
		Subject string `json:"subject"`
		Data    struct {
			OrderID string `json:"order_id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(payload, &e); err != nil {
		return err
	}
	if e.Subject != e.Data.OrderID {
		return fmt.Errorf("subject %s differs from data's order_id %s", e.Subject, e.Data.OrderID)
	}
	return nil
}

// The event of a refunded late charge matches its contract, says what was
// refunded and, in the envelope's time, when, and continues the trace of the
// request that cancelled the payment. That it reaches order-api's queue, and
// no other, is tested with the broker's definitions in libs/go/rabbitmq.
func TestLateChargeRefundedEventMatchesItsContract(t *testing.T) {
	e := newEnv(t)
	id := lateCharge(t, e)
	e.clock.advance(1500 * time.Millisecond)
	e.provider.on(routeRefund, refunded)
	e.svc.RefundLateCharges(t.Context())

	var eventID, topic, aggregate, typ, cancelTrace string
	var payload []byte
	var refundedAt time.Time
	if err := e.pool.QueryRow(t.Context(), `SELECT o.id::text, o.aggregatetype, o.aggregateid, o.type, o.payload, p.cancel_traceparent, r.refunded_at
		FROM outbox o, payments p, late_charge_refunds r WHERE r.confirmed_by = 'provider'`).Scan(&eventID, &topic, &aggregate, &typ, &payload, &cancelTrace, &refundedAt); err != nil {
		t.Fatal(err)
	}
	if topic != "payments" || aggregate != id || typ != TypeLateChargeRefunded {
		t.Errorf("outbox row %s/%s/%s, want payments/%s/%s", topic, aggregate, typ, id, TypeLateChargeRefunded)
	}
	if err := checkLateChargeRefunded(payload); err != nil {
		t.Fatalf("%v\n%s", err, payload)
	}
	var got struct {
		ID          string `json:"id"`
		Source      string `json:"source"`
		Type        string `json:"type"`
		Time        string `json:"time"`
		TraceParent string `json:"traceparent"`
		Data        struct {
			OrderID  string `json:"order_id"`
			Amount   int64  `json:"amount"`
			Currency string `json:"currency"`
		} `json:"data"`
	}
	if err := json.Unmarshal(payload, &got); err != nil {
		t.Fatal(err)
	}
	confirmed := e.clock.now().UTC().Format("2006-01-02T15:04:05.000Z")
	if got.ID != eventID || got.Source != "/payment-api" || got.Type != "labflow.payment.late_charge_refunded.v1" ||
		got.Data.OrderID != id || got.Data.Amount != lateAmount || got.Data.Currency != "EUR" ||
		got.Time != confirmed || !refundedAt.Equal(e.clock.now()) {
		t.Errorf("event %s, refund recorded at %v; want %d EUR of order %s refunded at %s", payload, refundedAt, lateAmount, id, confirmed)
	}

	// The refund's span is a child of the cancellation request's, and the
	// event carries the refund's span.
	var refund sdktrace.ReadOnlySpan
	for _, s := range spans.Ended() {
		if s.Name() == "refund late charge" && slices.Contains(s.Attributes(), attribute.String("labflow.order_id", id)) {
			refund = s
		}
	}
	if refund == nil {
		t.Fatal("no span for the refund")
	}
	parent := fmt.Sprintf("00-%s-%s-01", refund.Parent().TraceID(), refund.Parent().SpanID())
	self := fmt.Sprintf("00-%s-%s-01", refund.SpanContext().TraceID(), refund.SpanContext().SpanID())
	if cancelTrace == "" || parent != cancelTrace || got.TraceParent != self || refund.Parent().TraceID() != refund.SpanContext().TraceID() {
		t.Errorf("cancellation %s, refund span %s with parent %s, event %s: not one trace", cancelTrace, self, parent, got.TraceParent)
	}
}

func TestRefundBacklogGauges(t *testing.T) {
	e := newEnv(t)
	lateCharge(t, e)
	e.clock.advance(25 * time.Minute)
	e.svc.measureBacklog(t.Context())
	if needing, age := testutil.ToFloat64(refundsNeedingAttention), testutil.ToFloat64(oldestUnsettledRefund); needing != 0 || age != 1500 {
		t.Errorf("with a refund requested 25 minutes ago: %v needing attention, oldest unsettled %v s; want 0 and 1500", needing, age)
	}
	e.provider.on(routeRefund, refundRefused)
	e.svc.RefundLateCharges(t.Context())
	e.svc.measureBacklog(t.Context())
	if needing, age := testutil.ToFloat64(refundsNeedingAttention), testutil.ToFloat64(oldestUnsettledRefund); needing != 1 || age != 0 {
		t.Errorf("with the refund refused: %v needing attention, oldest unsettled %v s; want 1 and 0", needing, age)
	}
}

// watched reports whether the order's cancelled payment is still due for a
// read of its charge.
func (e env) watched(t *testing.T, id string) bool {
	t.Helper()
	return e.count(t, `SELECT count(*) FROM payments WHERE order_id = $1 AND late_check_at IS NOT NULL`, id) == 1
}

// A person who finds, after a watch was abandoned, that the provider did
// charge the cancelled payment has the charge read again: the read finds it
// paid and the refund takes its usual course. Nothing else is watched again.
func TestWatchChargeByHand(t *testing.T) {
	t.Run("an ended watch is restarted and finds the late charge", func(t *testing.T) {
		e := newEnv(t)
		id := cancelled(t, e)
		e.exec(t, `UPDATE payments SET late_check_at = NULL WHERE order_id = $1`, id) // as EndWatch leaves it
		e.clock.advance(72 * time.Hour)
		line, err := e.svc.WatchChargeByHand(t.Context(), id)
		if err != nil || !strings.HasPrefix(line, "watching the charge of order "+id+" again") || !e.watched(t, id) {
			t.Fatalf("got %q, %v, watched %t; want one line and the watch restarted", line, err, e.watched(t, id))
		}
		e.provider.on(routeGet, succeededCharge)
		if n := e.svc.WatchCancelled(t.Context()); n != 1 || e.watched(t, id) {
			t.Fatalf("%d reads, watched %t; want 1 and the watch ended", n, e.watched(t, id))
		}
		if status, _, _ := e.refund(t, id); status != RefundRequested {
			t.Fatalf("refund %q after the read, want requested", status)
		}
	})
	t.Run("a watch in progress is left alone", func(t *testing.T) {
		e := newEnv(t)
		id := cancelled(t, e)
		before := e.count(t, `SELECT extract(epoch FROM late_check_at)::int FROM payments WHERE order_id = $1`, id)
		e.clock.advance(time.Second)
		if line, err := e.svc.WatchChargeByHand(t.Context(), id); err == nil || !strings.Contains(err.Error(), "not watched again") {
			t.Fatalf("got %q, %v; want an error", line, err)
		}
		if after := e.count(t, `SELECT extract(epoch FROM late_check_at)::int FROM payments WHERE order_id = $1`, id); after != before {
			t.Errorf("the next read moved from %d to %d", before, after)
		}
	})
	t.Run("a late charge already found is left to its refund", func(t *testing.T) {
		e := newEnv(t)
		id := lateCharge(t, e)
		if line, err := e.svc.WatchChargeByHand(t.Context(), id); err == nil || e.watched(t, id) {
			t.Fatalf("got %q, %v, watched %t; want an error and no watch", line, err, e.watched(t, id))
		}
	})
	t.Run("a payment that is not cancelled, or an ID that is no order's", func(t *testing.T) {
		e := newEnv(t)
		e.provider.script(approved, nil)
		id := orderID()
		e.pay(t, id, 100)
		for _, arg := range []string{id, orderID(), "not-an-id"} {
			if line, err := e.svc.WatchChargeByHand(t.Context(), arg); err == nil {
				t.Errorf("%s: got %q, want an error", arg, line)
			}
		}
		if e.watched(t, id) {
			t.Error("a succeeded payment is watched")
		}
	})
}

// The read 24 hours after the cancellation is leased like every other, and
// only a conclusive answer ends the watch: a process that dies after claiming
// it, or a read that fails, leaves it due again.
func TestLastReadOfACancelledChargeIsNotLost(t *testing.T) {
	t.Run("restart after the final claim", func(t *testing.T) {
		e := newEnv(t)
		id := cancelled(t, e)
		e.provider.on(routeGet, canceledCharge)
		e.clock.advance(lateCheckWindow)
		// The process dies between claiming the read and calling the provider.
		if _, ok, err := e.svc.store.ClaimLateCheck(t.Context(), e.clock.now()); err != nil || !ok {
			t.Fatalf("ClaimLateCheck = %t, %v", ok, err)
		}
		if n := e.svc.WatchCancelled(t.Context()); n != 0 || !e.watched(t, id) {
			t.Fatalf("inside the dead claim's lease: %d reads, watched %t; want none and true", n, e.watched(t, id))
		}
		e.clock.advance(lateCheckMax)
		if n := e.svc.WatchCancelled(t.Context()); n != 1 || e.provider.calls(routeGet) != 1 || e.watched(t, id) {
			t.Fatalf("after the lease: %d reads, %d calls, watched %t; want the last read made and the watch ended",
				n, e.provider.calls(routeGet), e.watched(t, id))
		}
	})
	// The provider read the charge before the 24th hour and its answer came
	// after: the charge may have been paid in between, so another read is due.
	t.Run("a read asked for before the last hour's end and answered after", func(t *testing.T) {
		e := newEnv(t)
		id := cancelled(t, e)
		e.clock.advance(lateCheckWindow - time.Second)
		e.provider.on(routeGet, func(w http.ResponseWriter, r *http.Request) {
			e.clock.advance(2 * time.Second)
			canceledCharge(w, r)
		})
		// The second read, asked for after the 24th hour, is the last.
		if n := e.svc.WatchCancelled(t.Context()); n != 2 || e.watched(t, id) {
			t.Fatalf("%d reads, watched %t; want 2 and the watch ended: the first was asked for before the 24th hour", n, e.watched(t, id))
		}
	})
	t.Run("a failed final read, then a late success", func(t *testing.T) {
		e := newEnv(t)
		id := cancelled(t, e)
		e.clock.advance(lateCheckWindow)
		e.provider.on(routeGet, serverError)
		if n := e.svc.WatchCancelled(t.Context()); n != 1 || !e.watched(t, id) {
			t.Fatalf("failed final read: %d reads, watched %t; want 1 and still watched", n, e.watched(t, id))
		}
		e.clock.advance(lateCheckMax)
		e.provider.on(routeGet, succeededCharge)
		if n := e.svc.WatchCancelled(t.Context()); n != 1 || e.watched(t, id) {
			t.Fatalf("next read: %d reads, watched %t; want 1 and the watch ended", n, e.watched(t, id))
		}
		if status, _, _ := e.refund(t, id); status != RefundRequested {
			t.Fatalf("refund %q after the late success, want requested", status)
		}
	})
	// Bounded: 48 hours after the cancellation the watch is abandoned, and counted.
	t.Run("final reads that keep failing", func(t *testing.T) {
		var logs bytes.Buffer
		e := newEnvLogging(t, &logs)
		id := cancelled(t, e)
		abandoned := testutil.ToFloat64(lateChecksAbandoned)
		e.provider.on(routeGet, serverError)
		e.clock.advance(lateCheckWindow)
		for hour := 24; hour <= 48; hour++ {
			if !e.watched(t, id) {
				t.Fatalf("the watch ended before hour %d without a conclusive read", hour)
			}
			if got := testutil.ToFloat64(lateChecksAbandoned) - abandoned; got != 0 {
				t.Fatalf("the watch was abandoned before hour %d", hour)
			}
			if n := e.svc.WatchCancelled(t.Context()); n != 1 {
				t.Fatalf("%d reads at hour %d, want 1", n, hour)
			}
			e.clock.advance(time.Hour)
		}
		if got := testutil.ToFloat64(lateChecksAbandoned) - abandoned; got != 1 || e.watched(t, id) {
			t.Errorf("48 hours after the cancellation: %v watches abandoned, watched %t; want 1 and false", got, e.watched(t, id))
		}
		if n := e.svc.WatchCancelled(t.Context()); n != 0 {
			t.Errorf("%d reads after the watch was abandoned", n)
		}
		if !strings.Contains(logs.String(), "no longer watched") || !strings.Contains(logs.String(), id) {
			t.Errorf("no log line says the order's watch was abandoned: %s", logs.String())
		}
		if n := e.count(t, `SELECT count(*) FROM late_charge_refunds`); n != 0 {
			t.Errorf("%d refunds for a charge that was never read as paid", n)
		}
	})
}

// A due refund is requested in a round that has more slow reads of cancelled
// charges than it can make: refunds do not wait behind them.
func TestDueRefundIsNotStarvedBySlowReads(t *testing.T) {
	e := newEnv(t)
	id := lateCharge(t, e)
	const slowReads = 10
	e.exec(t, `INSERT INTO payments (order_id, status, psp_charge_id, cancelled_at, late_check_at)
		SELECT gen_random_uuid(), 'cancelled', 'ch_slow_' || i, $1::timestamptz - interval '1 hour', $1::timestamptz - interval '1 minute'
		FROM generate_series(1, $2::int) i`, e.clock.now(), slowReads)
	for i := 1; i <= slowReads; i++ {
		e.provider.issue(fmt.Sprintf("ch_slow_%d", i), 0)
	}
	// Each read takes 30 ms, so the round of 150 ms holds 5 of the 10.
	e.provider.on(routeGet, delayed(30*time.Millisecond, serverError))
	e.provider.on(routeRefund, refunded)
	round, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	e.svc.round(round, time.Minute)
	if n := e.count(t, `SELECT count(*) FROM payments WHERE late_check_at <= $1`, e.clock.now()); n == 0 {
		t.Fatal("the round made every read: the test needs more reads than a round holds")
	}
	if status, _, _ := e.refund(t, id); status != RefundConfirmed || e.provider.calls(routeRefund) != 1 {
		t.Errorf("refund %s after %d requests, want it confirmed after 1: it waited behind the reads", status, e.provider.calls(routeRefund))
	}
}

// A refund is not taken when the round ends sooner than a call to the
// provider can time out: cut short, the call would not count as unanswered,
// yet its claim would put the next one off by ten minutes.
func TestRefundIsNotTakenWithoutRoomForItsCall(t *testing.T) {
	e := newEnv(t)
	id := lateCharge(t, e)
	e.provider.on(routeRefund, refunded)
	round, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond) // the provider's timeout is 50 ms
	defer cancel()
	if n := e.svc.RefundLateCharges(round); n != 0 || e.provider.calls(routeRefund) != 0 {
		t.Fatalf("worked on %d refunds with %d requests, want none", n, e.provider.calls(routeRefund))
	}
	if n := e.count(t, `SELECT count(*) FROM late_charge_refunds WHERE order_id = $1 AND claims = 0 AND next_attempt_at <= $2`, id, e.clock.now()); n != 1 {
		t.Errorf("the refund was claimed, or is no longer due")
	}
}

// A worker that outlived its claim cannot overwrite what the next claim
// recorded: its unanswered request, arriving after the refund was recorded
// as pending, changes nothing.
func TestStaleRefundResultChangesNothing(t *testing.T) {
	e := newEnv(t)
	id := lateCharge(t, e)
	// The first worker claims the refund; its request hangs beyond the claim.
	stale, ok, err := e.svc.store.ClaimRefund(t.Context(), e.clock.now())
	if err != nil || !ok {
		t.Fatalf("ClaimRefund = %t, %v", ok, err)
	}
	e.clock.advance(refundRetry)
	e.provider.on(routeRefund, refundPending)
	if n := e.svc.RefundLateCharges(t.Context()); n != 1 {
		t.Fatalf("the second worker took %d refunds, want 1", n)
	}
	recorded := e.clock.now()
	// Only now does the first worker's request end, unanswered.
	e.provider.on(routeRefund, serverError)
	e.svc.refund(t.Context(), stale)
	if n := e.count(t, `SELECT count(*) FROM late_charge_refunds WHERE order_id = $1 AND status = 'pending' AND psp_refund_id = 're_1'
		AND attempts = 0 AND next_attempt_at = $2`, id, recorded.Add(refundPoll)); n != 1 {
		status, _, attempts := e.refund(t, id)
		t.Errorf("after the stale result: refund %s with %d unanswered attempts; want it pending as re_1 with none, read again a minute after it was recorded", status, attempts)
	}
	// A stale confirmation writes no event either.
	e.provider.on(routeRefund, refunded)
	e.svc.refund(t.Context(), stale)
	if status, _, _ := e.refund(t, id); status != RefundPending || e.events(t) != 0 {
		t.Errorf("after a stale confirmation: refund %s with %d events, want pending with none", status, e.events(t))
	}
}

// A refund the provider leaves pending for more than 5 days after it was
// first requested is handed to a person, which ends its polling (D51).
func TestRefundPendingForFiveDaysNeedsAPerson(t *testing.T) {
	for name, read := range map[string]answer{
		"still pending": respond(http.StatusOK, refundAnswer("pending")),
		"not read":      serverError,
	} {
		t.Run(name, func(t *testing.T) {
			var logs bytes.Buffer
			e := newEnvLogging(t, &logs)
			id := lateCharge(t, e)
			e.provider.on(routeRefund, refundPending)
			e.provider.on(routeGetRefund, read)
			e.svc.RefundLateCharges(t.Context())
			needing := testutil.ToFloat64(lateChargeRefunds.WithLabelValues(RefundNeedsAttention))

			e.clock.advance(refundPendingLimit)
			if n := e.svc.RefundLateCharges(t.Context()); n != 1 {
				t.Fatalf("%d refunds read after 5 days, want 1", n)
			}
			if status, _, _ := e.refund(t, id); status != RefundPending {
				t.Fatalf("refund %s exactly 5 days after it was requested, want pending", status)
			}
			e.clock.advance(refundPoll)
			e.svc.RefundLateCharges(t.Context())
			if status, _, _ := e.refund(t, id); status != RefundNeedsAttention {
				t.Fatalf("refund %s after more than 5 days pending, want needs_attention", status)
			}
			if got := testutil.ToFloat64(lateChargeRefunds.WithLabelValues(RefundNeedsAttention)) - needing; got != 1 {
				t.Errorf(`payment_late_charge_refunds_total{outcome="needs_attention"} grew by %v, want 1`, got)
			}
			if !strings.Contains(logs.String(), "pending for more than 5 days") || !strings.Contains(logs.String(), `"refund_id":"re_1"`) ||
				strings.Contains(logs.String(), "not refunded") {
				t.Errorf("the log does not say what is known about the refund: %s", logs.String())
			}
			// Its polling has ended, and it wrote no event.
			calls := e.provider.calls(routeGetRefund)
			e.clock.advance(24 * time.Hour)
			if n := e.svc.RefundLateCharges(t.Context()); n != 0 || e.provider.calls(routeGetRefund) != calls || e.events(t) != 0 {
				t.Errorf("after needs_attention: %d refunds worked, %d reads more, %d events; want none",
					n, e.provider.calls(routeGetRefund)-calls, e.events(t))
			}
		})
	}
}

// The log line of a refund that needs a person says the customer is not
// refunded only when the provider refused: after unanswered requests the
// outcome is unknown, and the line names the idempotency key to look the
// refund up by before refunding again.
func TestRefundNeedingAPersonSaysWhatIsKnown(t *testing.T) {
	t.Run("refused", func(t *testing.T) {
		var logs bytes.Buffer
		e := newEnvLogging(t, &logs)
		lateCharge(t, e)
		e.provider.on(routeRefund, refundRefused)
		e.svc.RefundLateCharges(t.Context())
		if !strings.Contains(logs.String(), "the provider refused this refund, so the customer is charged and not refunded unless") ||
			!strings.Contains(logs.String(), `"failure_code":"expired_or_canceled_card"`) {
			t.Errorf("the log does not say the provider refused the refund: %s", logs.String())
		}
	})
	t.Run("unanswered", func(t *testing.T) {
		var logs bytes.Buffer
		e := newEnvLogging(t, &logs)
		id := lateCharge(t, e)
		e.provider.on(routeRefund, serverError)
		for range refundAttempts {
			e.svc.RefundLateCharges(t.Context())
			e.clock.advance(refundRetry)
		}
		if status, _, _ := e.refund(t, id); status != RefundNeedsAttention {
			t.Fatalf("refund %s after %d unanswered requests, want needs_attention", status, refundAttempts)
		}
		if strings.Contains(logs.String(), "not refunded") || !strings.Contains(logs.String(), "whether the customer is refunded is unknown") ||
			!strings.Contains(logs.String(), `"idempotency_key":"refund-`+id+`"`) {
			t.Errorf("the log claims an outcome nobody knows, or does not name the idempotency key to check: %s", logs.String())
		}
	})
}

// A person confirms by hand a refund that needs attention, or is pending:
// it becomes confirmed and its event is written, as when the provider
// confirms one. Again, it does nothing; any other refund is an error.
func TestConfirmRefundByHand(t *testing.T) {
	tests := []struct {
		name string
		// refund answers the refund request, sent requests times, which
		// leaves the refund in the status from.
		refund   answer
		requests int
		from     string
		wantErr  string
	}{
		{name: "refused by the provider", refund: refundRefused, requests: 1, from: RefundNeedsAttention},
		{name: "left unanswered", refund: serverError, requests: refundAttempts, from: RefundNeedsAttention},
		{name: "pending at the provider", refund: refundPending, requests: 1, from: RefundPending},
		{name: "still being requested", refund: serverError, requests: 1, from: RefundRequested, wantErr: "still being requested"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newEnv(t)
			id := lateCharge(t, e)
			e.provider.on(routeRefund, tt.refund)
			for range tt.requests {
				e.svc.RefundLateCharges(t.Context())
				e.clock.advance(refundRetry)
			}
			if status, _, _ := e.refund(t, id); status != tt.from {
				t.Fatalf("refund %s before the command, want %s", status, tt.from)
			}
			confirmed := testutil.ToFloat64(lateChargeRefunds.WithLabelValues(RefundConfirmed))

			line, err := e.svc.ConfirmRefundByHand(t.Context(), id)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) || e.events(t) != 0 {
					t.Fatalf("got %q, %v with %d events; want an error saying %q and no event", line, err, e.events(t), tt.wantErr)
				}
				if status, _, _ := e.refund(t, id); status != tt.from {
					t.Errorf("refund %s after the refused command, want it left %s", status, tt.from)
				}
				return
			}
			if err != nil || !strings.HasPrefix(line, "confirmed the refund of order "+id) || !strings.Contains(line, "was "+tt.from) {
				t.Fatalf("got %q, %v; want one line saying the refund was confirmed", line, err)
			}
			var payload []byte
			var eventID string
			if err := e.pool.QueryRow(t.Context(), `SELECT o.id::text, o.payload FROM outbox o JOIN late_charge_refunds r ON r.order_id::text = o.aggregateid
				WHERE r.order_id = $1 AND r.status = 'confirmed' AND r.confirmed_by = 'operator' AND r.refunded_at = $2 AND r.next_attempt_at IS NULL`, id, e.clock.now()).Scan(&eventID, &payload); err != nil {
				t.Fatalf("no refund confirmed by the operator with its event: %v", err)
			}
			if err := checkLateChargeRefunded(payload); err != nil || !strings.Contains(line, eventID) {
				t.Errorf("event %s: %v; the line %q must name it", payload, err, line)
			}
			if got := testutil.ToFloat64(lateChargeRefunds.WithLabelValues(RefundConfirmed)) - confirmed; got != 1 {
				t.Errorf(`payment_late_charge_refunds_total{outcome="confirmed"} grew by %v, want 1`, got)
			}

			// Again: nothing, and it says so. The workers leave it alone too.
			line, err = e.svc.ConfirmRefundByHand(t.Context(), id)
			if err != nil || !strings.Contains(line, "already confirmed: nothing done") || e.events(t) != 1 {
				t.Errorf("again: %q, %v with %d events; want nothing done and 1 event", line, err, e.events(t))
			}
			calls := e.provider.calls(routeRefund) + e.provider.calls(routeGetRefund)
			e.clock.advance(24 * time.Hour)
			if n := e.svc.RefundLateCharges(t.Context()); n != 0 || e.provider.calls(routeRefund)+e.provider.calls(routeGetRefund) != calls {
				t.Errorf("the confirmed refund was worked on again")
			}
		})
	}

	e := newEnv(t)
	for name, id := range map[string]string{
		"an order without a payment":       orderID(),
		"a cancelled order, never charged": cancelled(t, e),
		"not an order ID":                  "42",
	} {
		if line, err := e.svc.ConfirmRefundByHand(t.Context(), id); err == nil || line != "" || e.events(t) != 0 {
			t.Errorf("%s: got %q, %v; want an error", name, line, err)
		} else if name != "not an order ID" && !strings.Contains(err.Error(), "order "+id+" has no refund of a late charge") {
			t.Errorf("%s: error %q does not say the order has no refund", name, err)
		}
	}
}
