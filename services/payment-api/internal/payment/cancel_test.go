package payment

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/thiagogenez/labflow/libs/go/idempotency"
)

// The fake provider's answers about the charge ch_1.
var (
	pendingCharge  = created("ch_1", StatusPending)
	canceledCharge = respond(http.StatusOK, `{"id":"ch_1","status":"canceled"}`)
	declinedCharge = respond(http.StatusPaymentRequired, `{"charge":"ch_1","code":"card_declined","decline_code":"insufficient_funds"}`)
	serverError    = respond(http.StatusInternalServerError, `{}`)
)

// cancel asks for the order's cancellation.
func (e env) cancel(t *testing.T, id string) (int, map[string]any) {
	t.Helper()
	return e.do(t, httptest.NewRequest(http.MethodPost, "/v1/payments/"+id+"/cancel", nil))
}

func (e env) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	if err := e.pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (e env) exec(t *testing.T, query string, args ...any) {
	t.Helper()
	if _, err := e.pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatal(err)
	}
}

func TestCancel(t *testing.T) {
	refusal := func(code, charge string) answer {
		return respond(http.StatusBadRequest, `{"code":"`+code+`","charge":`+charge+`}`)
	}
	tests := []struct {
		name string
		// pay answers the charge of the payment made first; nil makes none.
		pay answer
		// charge answers a charge request, which a cancellation never makes.
		charge      answer
		cancel      answer
		wantCode    int
		wantStatus  string
		wantResult  string
		wantCharges int // charge requests in all
		wantCancels int // cancellations asked of the provider
	}{
		{name: "pending charge cancelled", pay: pendingCharge, cancel: canceledCharge,
			wantCode: http.StatusOK, wantStatus: StatusCancelled, wantResult: "cancelled", wantCharges: 1, wantCancels: 1},
		{name: "payment already succeeded", pay: approved,
			wantCode: http.StatusOK, wantStatus: StatusSucceeded, wantResult: "succeeded", wantCharges: 1},
		{name: "payment already failed", pay: declinedCharge,
			wantCode: http.StatusOK, wantStatus: StatusFailed, wantResult: "failed", wantCharges: 1},
		{name: "charge succeeded at the provider meanwhile", pay: pendingCharge,
			cancel:   refusal("charge_already_succeeded", `{"id":"ch_1","status":"succeeded"}`),
			wantCode: http.StatusOK, wantStatus: StatusSucceeded, wantResult: "succeeded", wantCharges: 1, wantCancels: 1},
		{name: "charge failed at the provider meanwhile", pay: pendingCharge,
			cancel:   refusal("charge_already_failed", `{"id":"ch_1","status":"failed","failure_code":"insufficient_funds"}`),
			wantCode: http.StatusOK, wantStatus: StatusFailed, wantResult: "failed", wantCharges: 1, wantCancels: 1},
		{name: "provider refuses for now", pay: pendingCharge,
			cancel:   refusal("charge_not_cancelable", `{"id":"ch_1","status":"pending"}`),
			wantCode: http.StatusAccepted, wantStatus: StatusPending, wantResult: "pending", wantCharges: 1, wantCancels: 1},
		{name: "provider does not answer", pay: pendingCharge, cancel: delayed(200*time.Millisecond, canceledCharge),
			wantCode: http.StatusAccepted, wantStatus: StatusPending, wantResult: "pending", wantCharges: 1, wantCancels: 1},
		{name: "provider error", pay: pendingCharge, cancel: serverError,
			wantCode: http.StatusAccepted, wantStatus: StatusPending, wantResult: "pending", wantCharges: 1, wantCancels: 1},
		{name: "provider does not know the charge", pay: pendingCharge, cancel: respond(http.StatusNotFound, `{}`),
			wantCode: http.StatusAccepted, wantStatus: StatusPending, wantResult: "pending", wantCharges: 1, wantCancels: 1},
		{name: "refusal whose code and charge disagree", pay: pendingCharge,
			cancel:   refusal("charge_already_succeeded", `{"id":"ch_1","status":"pending"}`),
			wantCode: http.StatusAccepted, wantStatus: StatusPending, wantResult: "pending", wantCharges: 1, wantCancels: 1},
		{name: "refusal with an unknown code", pay: pendingCharge,
			cancel:   refusal("something_new", `{"id":"ch_1","status":"succeeded"}`),
			wantCode: http.StatusAccepted, wantStatus: StatusPending, wantResult: "pending", wantCharges: 1, wantCancels: 1},
		{name: "cancellation of another charge", pay: pendingCharge, cancel: respond(http.StatusOK, `{"id":"ch_other","status":"canceled"}`),
			wantCode: http.StatusAccepted, wantStatus: StatusPending, wantResult: "pending", wantCharges: 1, wantCancels: 1},
		{name: "cancellation that left the charge pending", pay: pendingCharge, cancel: respond(http.StatusOK, `{"id":"ch_1","status":"pending"}`),
			wantCode: http.StatusAccepted, wantStatus: StatusPending, wantResult: "pending", wantCharges: 1, wantCancels: 1},
		{name: "no payment recorded",
			wantCode: http.StatusOK, wantStatus: StatusCancelled, wantResult: "no_payment"},
		// The charge request went unanswered: whether the provider holds a
		// charge is unknown, and the cancellation does not ask.
		{name: "no charge ID: left to the resolver", pay: hang, charge: approved, cancel: canceledCharge,
			wantCode: http.StatusAccepted, wantStatus: StatusPending, wantResult: "pending", wantCharges: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newEnv(t)
			id := orderID()
			if tt.pay != nil {
				e.provider.script(tt.pay, nil)
				e.pay(t, id, 13240)
			}
			e.provider.script(tt.charge, nil)
			e.provider.on(routeCancel, tt.cancel)
			before := testutil.ToFloat64(cancellations.WithLabelValues(tt.wantResult))

			code, out := e.cancel(t, id)
			if code != tt.wantCode || out["status"] != tt.wantStatus || out["order_id"] != id {
				t.Fatalf("cancel answered %d %v, want %d %s", code, out, tt.wantCode, tt.wantStatus)
			}
			if got := e.status(t, id); got != tt.wantStatus {
				t.Errorf("stored status %q, want %q", got, tt.wantStatus)
			}
			if got := e.provider.calls(routeCharge); got != tt.wantCharges {
				t.Errorf("%d charge requests, want %d", got, tt.wantCharges)
			}
			if got := e.provider.calls(routeCancel); got != tt.wantCancels {
				t.Errorf("%d cancellations asked of the provider, want %d", got, tt.wantCancels)
			}
			for _, key := range e.provider.chargeKeys() {
				if key != idempotency.Quote(id) {
					t.Errorf("charge requested with the key %s, want the order ID", key)
				}
			}
			if got := testutil.ToFloat64(cancellations.WithLabelValues(tt.wantResult)) - before; got != 1 {
				t.Errorf("payment_cancellations_total{result=%q} grew by %v, want 1", tt.wantResult, got)
			}
			// An ordinary cancellation writes no event and refunds nothing.
			if n := e.count(t, `SELECT (SELECT count(*) FROM outbox) + (SELECT count(*) FROM late_charge_refunds)`); n != 0 {
				t.Errorf("%d events and refunds after a cancellation, want none", n)
			}
		})
	}
}

// Cancelling is repeatable without an Idempotency-Key: every request is
// answered from the payment as it then stands, so a caller that got 202
// learns of the cancellation by asking again, and a cancelled payment
// answers cancelled without another call to the provider.
func TestCancelRepeats(t *testing.T) {
	e := newEnv(t)
	id := orderID()
	e.provider.script(pendingCharge, nil)
	e.pay(t, id, 13240)

	e.provider.on(routeCancel, serverError)
	if code, out := e.cancel(t, id); code != http.StatusAccepted || out["status"] != StatusPending {
		t.Fatalf("unanswered cancellation: %d %v, want 202 pending", code, out)
	}
	e.provider.on(routeCancel, canceledCharge)
	if code, out := e.cancel(t, id); code != http.StatusOK || out["status"] != StatusCancelled || e.provider.calls(routeCancel) != 2 {
		t.Fatalf("repeat: %d %v after %d provider calls, want 200 cancelled after 2", code, out, e.provider.calls(routeCancel))
	}

	before := testutil.ToFloat64(cancellations.WithLabelValues("already_cancelled"))
	code, out := e.cancel(t, id)
	if code != http.StatusOK || out["status"] != StatusCancelled || e.provider.calls(routeCancel) != 2 {
		t.Fatalf("already cancelled: %d %v after %d provider calls, want the recorded cancellation", code, out, e.provider.calls(routeCancel))
	}
	if got := testutil.ToFloat64(cancellations.WithLabelValues("already_cancelled")) - before; got != 1 {
		t.Errorf(`payment_cancellations_total{result="already_cancelled"} grew by %v, want 1`, got)
	}
	if code, got := e.do(t, httptest.NewRequest(http.MethodGet, "/v1/payments/"+id, nil)); code != http.StatusOK || !reflect.DeepEqual(got, out) {
		t.Errorf("GET shows %d %v, want the same view %v", code, got, out)
	}
}

// A cancellation never sends the charge request, which may charge the
// customer: a pending payment without a charge ID answers 202 until the
// resolver has learnt its charge, and is cancelled by a later request.
func TestCancelWaitsForTheResolverToLearnTheCharge(t *testing.T) {
	e := newEnv(t)
	id := orderID()
	e.provider.script(hang, nil)
	e.pay(t, id, 13240)
	e.provider.script(pendingCharge, nil)
	e.provider.on(routeCancel, canceledCharge)
	if code, out := e.cancel(t, id); code != http.StatusAccepted || out["status"] != StatusPending ||
		e.provider.calls(routeCharge) != 1 || e.provider.calls(routeCancel) != 0 {
		t.Fatalf("before the resolver: %d %v after %d charge and %d cancel requests; want 202 pending after 1 and 0",
			code, out, e.provider.calls(routeCharge), e.provider.calls(routeCancel))
	}
	e.ageAll(t)
	if n := e.resolve(t); n != 1 || e.provider.calls(routeCharge) != 2 {
		t.Fatalf("the resolver tried %d payments with %d charge requests in all, want 1 and 2", n, e.provider.calls(routeCharge))
	}
	if code, out := e.cancel(t, id); code != http.StatusOK || out["status"] != StatusCancelled ||
		e.provider.calls(routeCharge) != 2 || e.provider.calls(routeCancel) != 1 {
		t.Fatalf("after the resolver: %d %v after %d charge and %d cancel requests; want 200 cancelled after 2 and 1",
			code, out, e.provider.calls(routeCharge), e.provider.calls(routeCancel))
	}
}

// A payment requested after its order's cancellation was recorded answers
// 409 and never reaches the provider (D51). While the answer to an earlier
// request for the order is still stored, the middleware replays that one;
// here it has expired.
func TestPaymentAfterARecordedCancellationIsNeverCharged(t *testing.T) {
	for _, tc := range []struct {
		name string
		// paid makes a payment, with a pending charge, before the cancellation.
		paid   bool
		amount int64
	}{
		{name: "cancelled before any payment was recorded", amount: 13240},
		{name: "cancelled after its charge was requested", paid: true, amount: 13240},
		{name: "another amount", paid: true, amount: 999},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			id := orderID()
			charges := 0
			if tc.paid {
				e.provider.script(pendingCharge, nil)
				e.pay(t, id, 13240)
				charges = 1
			}
			e.provider.on(routeCancel, canceledCharge)
			if code, out := e.cancel(t, id); code != http.StatusOK || out["status"] != StatusCancelled {
				t.Fatalf("cancel answered %d %v, want 200 cancelled", code, out)
			}

			e.provider.script(approved, approved)
			e.forget(t, id)
			code, out := e.pay(t, id, tc.amount)
			if code != http.StatusConflict || out["code"] != "payment_cancelled" || out["order_id"] != id {
				t.Errorf("payment of a cancelled order answered %d %v, want 409 payment_cancelled", code, out)
			}
			if got := e.provider.calls(routeCharge); got != charges {
				t.Errorf("%d charge requests reached the provider, want %d: a cancelled order was charged", got, charges)
			}
			if got := e.provider.calls(routeGet); got != 0 {
				t.Errorf("%d reads of the charge, want none", got)
			}
			if got := e.status(t, id); got != StatusCancelled {
				t.Errorf("status %q after the payment request, want cancelled", got)
			}
			// The resolver has nothing to settle either.
			e.exec(t, `UPDATE payments SET updated_at = now() - interval '1 hour'`)
			if n := e.resolve(t); n != 0 || e.provider.calls(routeCharge) != charges {
				t.Errorf("the resolver tried %d payments, with %d charge requests", n, e.provider.calls(routeCharge))
			}
		})
	}
}

// The resolver records a cancellation it finds at the provider: the provider
// cancelled the charge, and the answer to the request was lost.
func TestResolverRecordsACancellationFoundAtTheProvider(t *testing.T) {
	e := newEnv(t)
	e.provider.script(pendingCharge, canceledCharge)
	id := orderID()
	e.pay(t, id, 500)
	e.ageAll(t)
	e.resolve(t)
	if got := e.status(t, id); got != StatusCancelled {
		t.Fatalf("status %q, want cancelled", got)
	}
	if n := e.count(t, `SELECT count(*) FROM payments WHERE cancelled_at = $1 AND late_check_at = $2`,
		e.clock.now(), e.clock.now().Add(time.Minute)); n != 1 {
		t.Error("the cancellation has no time, or its charge is not read again a minute later")
	}
}

func TestCancelValidation(t *testing.T) {
	e := newEnv(t)
	id := orderID()
	for name, path := range map[string]string{
		"bad order id":        "/v1/payments/42/cancel",
		"upper-case order id": "/v1/payments/" + strings.ToUpper(id) + "/cancel",
		"uuid v4 order id":    "/v1/payments/" + uuid.NewString() + "/cancel",
	} {
		t.Run(name, func(t *testing.T) {
			if code, out := e.do(t, httptest.NewRequest(http.MethodPost, path, nil)); code != http.StatusBadRequest {
				t.Fatalf("status %d, want 400: %v", code, out)
			}
		})
	}
	if n := e.count(t, `SELECT count(*) FROM payments`); n != 0 {
		t.Errorf("%d payments recorded by refused requests", n)
	}
}

// A payment ends by its request's deadline, whatever its own limit. The
// middleware keeps the last 5 seconds before the deadline for storing the
// outcome, so a request with one second left does no work
// (labflow-platform#28).
func TestPaymentWorkEndsByTheRequestsDeadline(t *testing.T) {
	e := newEnv(t)
	e.provider.script(approved, nil)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	id := orderID()
	body := `{"order_id":"` + id + `","token":"tok_1","amount":100,"currency":"EUR"}`
	r := httptest.NewRequest(http.MethodPost, "/v1/payments", strings.NewReader(body)).WithContext(ctx)
	r.Header.Set(idempotency.Header, idempotency.Quote(id))
	if code, out := e.do(t, r); code != http.StatusInternalServerError {
		t.Errorf("payment with a second left: status %d %v, want 500", code, out)
	}
	if n := e.count(t, `SELECT count(*) FROM payments`); n != 0 || e.provider.calls(routeCharge) != 0 {
		t.Errorf("%d payments recorded and %d charges requested, want none", n, e.provider.calls(routeCharge))
	}
}

// Without the middleware, a cancellation keeps what it gave: its work goes
// on when order-api stops waiting, and ends by the request's deadline.
func TestCancelOutlivesItsCallerAndEndsByTheRequestsDeadline(t *testing.T) {
	e := newEnv(t)
	gone, leave := context.WithCancel(context.Background())
	leave()
	id := orderID()
	code, out := e.do(t, httptest.NewRequest(http.MethodPost, "/v1/payments/"+id+"/cancel", nil).WithContext(gone))
	if code != http.StatusOK || out["status"] != StatusCancelled || e.status(t, id) != StatusCancelled {
		t.Errorf("after the caller left: %d %v, stored %q; want the cancellation recorded", code, out, e.status(t, id))
	}

	past, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	late := orderID()
	code, out = e.do(t, httptest.NewRequest(http.MethodPost, "/v1/payments/"+late+"/cancel", nil).WithContext(past))
	if code != http.StatusInternalServerError || e.count(t, `SELECT count(*) FROM payments WHERE order_id = $1`, late) != 0 {
		t.Errorf("past the request's deadline: %d %v, want 500 and nothing recorded", code, out)
	}
}

// The provider client follows no redirect: the secret key and the charge go
// to no other host, and the outcome stays unknown.
func TestProviderFollowsNoRedirect(t *testing.T) {
	e := newEnv(t)
	elsewhere := newFakeProvider(t)
	elsewhere.script(approved, nil)
	other := httptest.NewServer(elsewhere)
	t.Cleanup(other.Close)
	e.provider.script(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", other.URL+"/v1/charges")
		w.WriteHeader(http.StatusTemporaryRedirect)
	}, nil)
	id := orderID()
	if code, out := e.pay(t, id, 100); code != http.StatusAccepted {
		t.Fatalf("redirected charge answered %d %v, want 202", code, out)
	}
	if n := elsewhere.calls(routeCharge); n != 0 {
		t.Errorf("the redirect was followed: %d requests reached the other host", n)
	}
}
