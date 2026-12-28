package psp

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/thiagogenez/labflow/libs/go/idempotency"
	"github.com/thiagogenez/labflow/libs/go/pgtest"
	"github.com/thiagogenez/labflow/services/psp-simulator/internal/card"
	"github.com/thiagogenez/labflow/services/psp-simulator/migrations"
)

// pk is public by design; sk is a secret, new on every run.
var (
	pk = "pk_test_local"
	sk = "sk_test_" + rand.Text()
)

func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }

func newAPI(t *testing.T, cfg Config) (http.Handler, *pgxpool.Pool) {
	t.Helper()
	pool := pgtest.NewDatabase(t, idempotency.Migration, migrations.Migration)
	log := slog.New(slog.DiscardHandler)
	cfg.PublishableKey, cfg.SecretKey = pk, sk
	mux := http.NewServeMux()
	Register(mux, NewStore(pool), idempotency.NewStore(pool, log), log, cfg)
	return mux, pool
}

func call(t *testing.T, h http.Handler, method, path, key, idemKey, body string) (int, map[string]any) {
	t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if key != "" {
		r.Header.Set("Authorization", "Bearer "+key)
	}
	if idemKey != "" {
		r.Header.Set(idempotency.Header, idempotency.Quote(idemKey))
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	var out map[string]any
	if w.Body.Len() > 0 {
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatalf("%s %s: invalid JSON %q", method, path, w.Body)
		}
	}
	return w.Code, out
}

func token(t *testing.T, h http.Handler, b card.Brand, o card.Outcome) string {
	t.Helper()
	tc, err := card.Generate(b, o, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(tc)
	code, out := call(t, h, http.MethodPost, "/v1/tokens", pk, "", string(body))
	if code != http.StatusCreated {
		t.Fatalf("create token: %d %v", code, out)
	}
	resp, _ := json.Marshal(out)
	if strings.Contains(string(resp), tc.Number) || strings.Contains(string(resp), "exp_") {
		t.Fatalf("the token response leaks card details: %s", resp)
	}
	return out["id"].(string)
}

func chargeBody(tok string) string {
	return `{"amount":13240,"currency":"EUR","token":"` + tok + `","metadata":{"order_id":"o-1"}}`
}

// chargeAmount is what chargeBody charges.
const chargeAmount = 13240

// charge pays with a new card of the outcome and returns the charge's ID,
// which a decline carries in its problem document.
func charge(t *testing.T, h http.Handler, o card.Outcome) string {
	t.Helper()
	_, out := call(t, h, http.MethodPost, "/v1/charges", sk, "charge-"+rand.Text(), chargeBody(token(t, h, card.Visa, o)))
	for _, member := range []string{"id", "charge"} {
		if id, ok := out[member].(string); ok {
			return id
		}
	}
	t.Fatalf("create charge: %v", out)
	return ""
}

// makeDue moves the settlement time of a row in charges or refunds into the past.
func makeDue(t *testing.T, pool *pgxpool.Pool, table, id string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), `UPDATE `+table+` SET resolve_at = now() - interval '1 second' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
}

func cancel(t *testing.T, h http.Handler, id string) (int, map[string]any) {
	t.Helper()
	return call(t, h, http.MethodPost, "/v1/charges/"+id+"/cancel", sk, "", "")
}

func refundBody(chargeID string, amount int64) string {
	return `{"charge":"` + chargeID + `","amount":` + strconv.FormatInt(amount, 10) + `}`
}

func refund(t *testing.T, h http.Handler, key, chargeID string, amount int64) (int, map[string]any) {
	t.Helper()
	return call(t, h, http.MethodPost, "/v1/refunds", sk, key, refundBody(chargeID, amount))
}

func TestCharges(t *testing.T) {
	h, _ := newAPI(t, Config{SlowDelay: 10 * time.Millisecond})
	tests := []struct {
		name       string
		brand      card.Brand
		outcome    card.Outcome
		wantStatus int
		wantCharge string
		wantCode   string
	}{
		{"approved", card.Visa, card.Approve, http.StatusCreated, StatusSucceeded, ""},
		{"declined", card.Mastercard, card.Decline, http.StatusPaymentRequired, "", "insufficient_funds"},
		{"slow but approved", card.Amex, card.Slow, http.StatusCreated, StatusSucceeded, ""},
		{"pending", card.Visa, card.Pending, http.StatusCreated, StatusPending, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code, out := call(t, h, http.MethodPost, "/v1/charges", sk, "key-"+tt.name, chargeBody(token(t, h, tt.brand, tt.outcome)))
			if code != tt.wantStatus {
				t.Fatalf("status %d, want %d: %v", code, tt.wantStatus, out)
			}
			if tt.wantCharge != "" && out["status"] != tt.wantCharge {
				t.Fatalf("charge status %v, want %s", out["status"], tt.wantCharge)
			}
			if tt.wantCode != "" && (out["decline_code"] != tt.wantCode || out["charge"] == nil) {
				t.Fatalf("problem %v, want decline_code %s and a charge id", out, tt.wantCode)
			}
		})
	}
}

func TestPendingChargesSettleWhenDue(t *testing.T) {
	h, pool := newAPI(t, Config{PendingDelay: time.Hour})
	for outcome, want := range map[card.Outcome]string{card.Pending: StatusSucceeded, card.PendingDecline: StatusFailed} {
		_, created := call(t, h, http.MethodPost, "/v1/charges", sk, "key-"+string(outcome), chargeBody(token(t, h, card.Visa, outcome)))
		id := created["id"].(string)
		if _, got := call(t, h, http.MethodGet, "/v1/charges/"+id, sk, "", ""); got["status"] != StatusPending {
			t.Fatalf("%s: settled before it was due: %v", outcome, got["status"])
		}
		if _, err := pool.Exec(context.Background(), `UPDATE charges SET resolve_at = now() - interval '1 second' WHERE id = $1`, id); err != nil {
			t.Fatal(err)
		}
		if _, got := call(t, h, http.MethodGet, "/v1/charges/"+id, sk, "", ""); got["status"] != want {
			t.Fatalf("%s: status %v, want %s", outcome, got["status"], want)
		}
	}
}

func TestTokenPaysOnce(t *testing.T) {
	h, _ := newAPI(t, Config{})
	tok := token(t, h, card.Visa, card.Approve)
	_, first := call(t, h, http.MethodPost, "/v1/charges", sk, "k1", chargeBody(tok))

	code, replay := call(t, h, http.MethodPost, "/v1/charges", sk, "k1", chargeBody(tok))
	if code != http.StatusCreated || replay["id"] != first["id"] {
		t.Fatalf("idempotent retry: %d %v, want the first charge %v", code, replay["id"], first["id"])
	}
	if code, out := call(t, h, http.MethodPost, "/v1/charges", sk, "k2", chargeBody(tok)); code != http.StatusBadRequest || out["code"] != "token_already_used" {
		t.Fatalf("second charge on the token: %d %v", code, out)
	}
}

// A retry must find its charge even if the provider died after charging and
// before it stored the idempotent response.
func TestRetryAfterLostResponseReturnsTheCharge(t *testing.T) {
	h, pool := newAPI(t, Config{})
	tok := token(t, h, card.Visa, card.Approve)
	_, first := call(t, h, http.MethodPost, "/v1/charges", sk, "k1", chargeBody(tok))

	// The state a crash between the charge and the stored response leaves.
	if _, err := pool.Exec(context.Background(), `UPDATE idempotency_keys
		SET completed = false, response_status = NULL, response_body = NULL, locked_until = now() - interval '1 second'
		WHERE key = 'k1'`); err != nil {
		t.Fatal(err)
	}
	code, retry := call(t, h, http.MethodPost, "/v1/charges", sk, "k1", chargeBody(tok))
	if code != http.StatusCreated || retry["id"] != first["id"] || retry["status"] != StatusSucceeded {
		t.Fatalf("retry after lost response: %d %v, want the charge %v", code, retry, first["id"])
	}
}

func TestRejectedRequests(t *testing.T) {
	h, _ := newAPI(t, Config{})
	tests := []struct {
		name, method, path, key, idemKey, body string
		want                                   int
		wantCode                               string
	}{
		{"token without key", http.MethodPost, "/v1/tokens", "", "", `{}`, http.StatusUnauthorized, ""},
		{"charge with publishable key", http.MethodPost, "/v1/charges", pk, "k", chargeBody("tok_x"), http.StatusUnauthorized, ""},
		{"charge without idempotency key", http.MethodPost, "/v1/charges", sk, "", chargeBody("tok_x"), http.StatusBadRequest, ""},
		{"unknown token", http.MethodPost, "/v1/charges", sk, "k1", chargeBody("tok_x"), http.StatusBadRequest, "invalid_token"},
		{"negative amount", http.MethodPost, "/v1/charges", sk, "k2", `{"amount":-1,"currency":"EUR","token":"tok_x"}`, http.StatusBadRequest, "invalid_amount"},
		{"lower-case currency", http.MethodPost, "/v1/charges", sk, "k3", `{"amount":1,"currency":"eur","token":"tok_x"}`, http.StatusBadRequest, "invalid_currency"},
		{"control character in metadata", http.MethodPost, "/v1/charges", sk, "k4", `{"amount":1,"currency":"EUR","token":"tok_x","metadata":{"a":"b\u0000"}}`, http.StatusBadRequest, "invalid_metadata"},
		{"bad card", http.MethodPost, "/v1/tokens", pk, "", `{"number":"4111111111111112","exp_month":12,"exp_year":2030,"cvc":"123"}`, http.StatusBadRequest, "incorrect_number"},
		{"expiry year overflow", http.MethodPost, "/v1/tokens", pk, "", `{"number":"4111111111111111","exp_month":12,"exp_year":40000,"cvc":"123"}`, http.StatusBadRequest, "invalid_expiry_year"},
		{"unknown charge", http.MethodGet, "/v1/charges/ch_missing", sk, "", "", http.StatusNotFound, ""},
		{"cancel without key", http.MethodPost, "/v1/charges/ch_x/cancel", "", "", "", http.StatusUnauthorized, ""},
		{"cancel with publishable key", http.MethodPost, "/v1/charges/ch_x/cancel", pk, "", "", http.StatusUnauthorized, ""},
		{"cancel unknown charge", http.MethodPost, "/v1/charges/ch_missing/cancel", sk, "", "", http.StatusNotFound, ""},
		{"refund without key", http.MethodPost, "/v1/refunds", "", "k", refundBody("ch_x", 1), http.StatusUnauthorized, ""},
		{"refund with publishable key", http.MethodPost, "/v1/refunds", pk, "k", refundBody("ch_x", 1), http.StatusUnauthorized, ""},
		{"refund without idempotency key", http.MethodPost, "/v1/refunds", sk, "", refundBody("ch_x", 1), http.StatusBadRequest, ""},
		{"refund of unknown charge", http.MethodPost, "/v1/refunds", sk, "k5", refundBody("ch_missing", 1), http.StatusBadRequest, "invalid_charge"},
		{"refund without charge", http.MethodPost, "/v1/refunds", sk, "k6", `{"amount":1}`, http.StatusBadRequest, "invalid_charge"},
		{"refund without amount", http.MethodPost, "/v1/refunds", sk, "k7", `{"charge":"ch_x"}`, http.StatusBadRequest, "invalid_amount"},
		{"refund of zero", http.MethodPost, "/v1/refunds", sk, "k8", refundBody("ch_x", 0), http.StatusBadRequest, "invalid_amount"},
		{"negative refund", http.MethodPost, "/v1/refunds", sk, "k9", refundBody("ch_x", -1), http.StatusBadRequest, "invalid_amount"},
		{"refund beyond exact integers", http.MethodPost, "/v1/refunds", sk, "k10", refundBody("ch_x", 1<<53), http.StatusBadRequest, "invalid_amount"},
		{"fractional refund", http.MethodPost, "/v1/refunds", sk, "k11", `{"charge":"ch_x","amount":1.5}`, http.StatusBadRequest, ""},
		{"read refund without key", http.MethodGet, "/v1/refunds/re_x", "", "", "", http.StatusUnauthorized, ""},
		{"read refund with publishable key", http.MethodGet, "/v1/refunds/re_x", pk, "", "", http.StatusUnauthorized, ""},
		{"unknown refund", http.MethodGet, "/v1/refunds/re_missing", sk, "", "", http.StatusNotFound, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code, out := call(t, h, tt.method, tt.path, tt.key, tt.idemKey, tt.body)
			if code != tt.want || (tt.wantCode != "" && out["code"] != tt.wantCode) {
				t.Fatalf("got %d %v, want %d %s", code, out, tt.want, tt.wantCode)
			}
		})
	}
}

// After the HTTP idempotency record expires, the charge itself still tells an
// identical retry from a different request with the same key.
func TestKeyOutlivesItsHTTPRecord(t *testing.T) {
	h, pool := newAPI(t, Config{})
	tok := token(t, h, card.Visa, card.Approve)
	_, first := call(t, h, http.MethodPost, "/v1/charges", sk, "k1", chargeBody(tok))
	if _, err := pool.Exec(context.Background(), `DELETE FROM idempotency_keys`); err != nil {
		t.Fatal(err)
	}
	if code, retry := call(t, h, http.MethodPost, "/v1/charges", sk, "k1", chargeBody(tok)); code != http.StatusCreated || retry["id"] != first["id"] {
		t.Fatalf("identical retry: %d %v, want the charge %v", code, retry["id"], first["id"])
	}
	other := `{"amount":1,"currency":"EUR","token":"` + tok + `","metadata":{"order_id":"o-1"}}`
	if code, out := call(t, h, http.MethodPost, "/v1/charges", sk, "k1", other); code != http.StatusUnprocessableEntity {
		t.Fatalf("same key, other amount: %d %v, want 422", code, out)
	}
	// With the HTTP record gone again, the charge alone refuses the other
	// request, and that refusal does not take the key over: the original
	// request still gets its charge (labflow-platform#28).
	if _, err := pool.Exec(context.Background(), `DELETE FROM idempotency_keys`); err != nil {
		t.Fatal(err)
	}
	if code, out := call(t, h, http.MethodPost, "/v1/charges", sk, "k1", other); code != http.StatusUnprocessableEntity {
		t.Fatalf("same key, other amount, record gone: %d %v, want 422", code, out)
	}
	if code, retry := call(t, h, http.MethodPost, "/v1/charges", sk, "k1", chargeBody(tok)); code != http.StatusCreated || retry["id"] != first["id"] {
		t.Fatalf("original request after the refusal: %d %v, want the charge %v", code, retry, first["id"])
	}
}

// A request with a used key and an unknown token fails validation before the
// charge can tell it is another request, so its 400 must not hold the key:
// the key's own request still gets its charge (labflow-platform#28).
func TestUnknownTokenLeavesTheKeyToItsOwnRequest(t *testing.T) {
	other := chargeBody("tok_unknown")
	t.Run("the 400 is not stored", func(t *testing.T) {
		h, pool := newAPI(t, Config{})
		tok := token(t, h, card.Visa, card.Approve)
		_, first := call(t, h, http.MethodPost, "/v1/charges", sk, "k1", chargeBody(tok))
		// The HTTP record expires; the charge stays.
		if _, err := pool.Exec(context.Background(), `DELETE FROM idempotency_keys`); err != nil {
			t.Fatal(err)
		}
		if code, out := call(t, h, http.MethodPost, "/v1/charges", sk, "k1", other); code != http.StatusBadRequest || out["code"] != "invalid_token" {
			t.Fatalf("same key, unknown token: %d %v, want 400 invalid_token", code, out)
		}
		if code, retry := call(t, h, http.MethodPost, "/v1/charges", sk, "k1", chargeBody(tok)); code != http.StatusCreated || retry["id"] != first["id"] {
			t.Fatalf("the key's own request after the 400: %d %v, want the charge %v", code, retry, first["id"])
		}
	})
	// The refused request may fail to let the key go, as when its deadline
	// passes or the process dies: the key's own request then waits out the
	// lease with 409 and takes the key over.
	t.Run("the key could not be released", func(t *testing.T) {
		h, pool := newAPI(t, Config{})
		tok := token(t, h, card.Visa, card.Approve)
		exec := func(query string) {
			t.Helper()
			if _, err := pool.Exec(context.Background(), query); err != nil {
				t.Fatal(err)
			}
		}
		exec(`CREATE FUNCTION fail_delete() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected'; END $$;
			CREATE TRIGGER keep_key BEFORE DELETE ON idempotency_keys FOR EACH ROW EXECUTE FUNCTION fail_delete()`)
		if code, out := call(t, h, http.MethodPost, "/v1/charges", sk, "k1", other); code != http.StatusBadRequest || out["code"] != "invalid_token" {
			t.Fatalf("unknown token: %d %v, want 400 invalid_token", code, out)
		}
		exec(`DROP TRIGGER keep_key ON idempotency_keys`)
		r := httptest.NewRequest(http.MethodPost, "/v1/charges", strings.NewReader(chargeBody(tok)))
		r.Header.Set("Authorization", "Bearer "+sk)
		r.Header.Set(idempotency.Header, idempotency.Quote("k1"))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusConflict || w.Header().Get("Retry-After") == "" {
			t.Fatalf("the key's own request inside the lease: %d, Retry-After %q; want 409 with Retry-After", w.Code, w.Header().Get("Retry-After"))
		}
		exec(`UPDATE idempotency_keys SET locked_until = now() - interval '1 second'`)
		code, charged := call(t, h, http.MethodPost, "/v1/charges", sk, "k1", chargeBody(tok))
		if code != http.StatusCreated || charged["status"] != StatusSucceeded {
			t.Fatalf("the key's own request after the lease: %d %v, want its charge", code, charged)
		}
		if code, replay := call(t, h, http.MethodPost, "/v1/charges", sk, "k1", chargeBody(tok)); code != http.StatusCreated || replay["id"] != charged["id"] {
			t.Fatalf("its retry: %d %v, want the charge %v", code, replay, charged["id"])
		}
	})
}

// A charge ends by its request's deadline, whatever its own limit. The
// middleware keeps the last 5 seconds before the deadline for storing the
// outcome, so a request with one second left does no work
// (labflow-platform#28).
func TestChargeEndsByTheRequestsDeadline(t *testing.T) {
	h, pool := newAPI(t, Config{})
	tok := token(t, h, card.Visa, card.Approve)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	r := httptest.NewRequest(http.MethodPost, "/v1/charges", strings.NewReader(chargeBody(tok))).WithContext(ctx)
	r.Header.Set("Authorization", "Bearer "+sk)
	r.Header.Set(idempotency.Header, idempotency.Quote("k1"))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	var charges int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM charges`).Scan(&charges); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusInternalServerError || charges != 0 {
		t.Fatalf("status %d with %d charges, want 500 and none", w.Code, charges)
	}
}

func TestCancelCharge(t *testing.T) {
	h, pool := newAPI(t, Config{PendingDelay: time.Hour})
	tests := []struct {
		name       string
		outcome    card.Outcome
		due        bool // the charge's resolve time passes before the cancellation
		want       int
		wantCode   string
		wantCharge string
	}{
		{"pending", card.Pending, false, http.StatusOK, "", StatusCanceled},
		{"pending that would fail", card.PendingDecline, false, http.StatusOK, "", StatusCanceled},
		{"succeeded", card.Approve, false, http.StatusBadRequest, "charge_already_succeeded", StatusSucceeded},
		{"failed", card.Decline, false, http.StatusBadRequest, "charge_already_failed", StatusFailed},
		{"pending, due to succeed", card.Pending, true, http.StatusBadRequest, "charge_already_succeeded", StatusSucceeded},
		{"pending, due to fail", card.PendingDecline, true, http.StatusBadRequest, "charge_already_failed", StatusFailed},
		{"not cancelable while pending", card.PendingUncancelable, false, http.StatusBadRequest, "charge_not_cancelable", StatusPending},
		{"not cancelable, due to succeed", card.PendingUncancelable, true, http.StatusBadRequest, "charge_already_succeeded", StatusSucceeded},
		{"late, while pending", card.PendingLate, false, http.StatusOK, "", StatusCanceled},
		{"late, due to succeed", card.PendingLate, true, http.StatusBadRequest, "charge_already_succeeded", StatusSucceeded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			id := charge(t, h, tt.outcome)
			if tt.due {
				makeDue(t, pool, "charges", id)
			}
			// Twice: a cancellation is safe to repeat and answers the same.
			for attempt := range 2 {
				code, out := cancel(t, h, id)
				got := out
				if tt.wantCode != "" {
					got, _ = out["charge"].(map[string]any)
				}
				if code != tt.want || out["code"] != any(nilIfEmpty(tt.wantCode)) ||
					got["id"] != id || got["object"] != "charge" || got["status"] != tt.wantCharge {
					t.Fatalf("attempt %d: %d %v, want %d %q with the charge %s", attempt+1, code, out, tt.want, tt.wantCode, tt.wantCharge)
				}
			}
			if _, got := call(t, h, http.MethodGet, "/v1/charges/"+id, sk, "", ""); got["status"] != tt.wantCharge {
				t.Fatalf("the charge reads %v after the cancellation, want %s", got["status"], tt.wantCharge)
			}
		})
	}
}

// nilIfEmpty is what a JSON member decodes to: nil when it is absent.
func nilIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func TestCanceledChargeNeverSettles(t *testing.T) {
	h, pool := newAPI(t, Config{PendingDelay: time.Hour})
	for _, outcome := range []card.Outcome{card.Pending, card.PendingDecline} {
		id := charge(t, h, outcome)
		if code, out := cancel(t, h, id); code != http.StatusOK || out["status"] != StatusCanceled {
			t.Fatalf("%s: cancel: %d %v", outcome, code, out)
		}
		makeDue(t, pool, "charges", id)
		if _, got := call(t, h, http.MethodGet, "/v1/charges/"+id, sk, "", ""); got["status"] != StatusCanceled {
			t.Fatalf("%s: a canceled charge settled as %v", outcome, got["status"])
		}
		if code, out := cancel(t, h, id); code != http.StatusOK || out["status"] != StatusCanceled {
			t.Fatalf("%s: cancel after its resolve time: %d %v", outcome, code, out)
		}
		if code, out := refund(t, h, "r-"+string(outcome), id, 1); code != http.StatusBadRequest || out["code"] != "charge_not_refundable" {
			t.Fatalf("%s: refund of a canceled charge: %d %v", outcome, code, out)
		}
	}
}

// A charge whose cancellation the provider refused still succeeds when due,
// and can then be refunded; TestCancelCharge covers the answer of each step.
func TestRefusedCancellationLeavesTheChargeToSucceed(t *testing.T) {
	h, pool := newAPI(t, Config{PendingDelay: time.Hour})
	id := charge(t, h, card.PendingUncancelable)
	if code, out := cancel(t, h, id); code != http.StatusBadRequest || out["code"] != "charge_not_cancelable" {
		t.Fatalf("cancel while pending: %d %v, want 400 charge_not_cancelable", code, out)
	}
	makeDue(t, pool, "charges", id)
	if code, out := refund(t, h, "uncancelable", id, chargeAmount); code != http.StatusCreated || out["status"] != StatusSucceeded {
		t.Fatalf("refund of the charge that succeeded: %d %v", code, out)
	}
}

// The charge a shop gives up on and that succeeds anyway, as with a provider
// that reports a capture after acknowledging the cancellation: it is canceled
// on request, succeeds later all the same and can then only be refunded. No
// other canceled charge settles (TestCanceledChargeNeverSettles).
func TestPendingLateChargeSucceedsAfterAcceptedCancel(t *testing.T) {
	h, pool := newAPI(t, Config{PendingDelay: time.Hour})
	id := charge(t, h, card.PendingLate)
	read := func() (int, map[string]any) { return call(t, h, http.MethodGet, "/v1/charges/"+id, sk, "", "") }
	steps := []struct {
		name       string
		act        func() (int, map[string]any)
		want       int
		wantCode   string
		wantCharge string // "" when the answer carries no charge
	}{
		{"read while pending", read, http.StatusOK, "", StatusPending},
		{"cancel while pending", func() (int, map[string]any) { return cancel(t, h, id) }, http.StatusOK, "", StatusCanceled},
		{"cancel again", func() (int, map[string]any) { return cancel(t, h, id) }, http.StatusOK, "", StatusCanceled},
		{"read once canceled", read, http.StatusOK, "", StatusCanceled},
		{"refund while canceled", func() (int, map[string]any) { return refund(t, h, "early", id, chargeAmount) }, http.StatusBadRequest, "charge_not_refundable", ""},
		{"read once due", func() (int, map[string]any) {
			makeDue(t, pool, "charges", id)
			return read()
		}, http.StatusOK, "", StatusSucceeded},
		{"cancel once succeeded", func() (int, map[string]any) { return cancel(t, h, id) }, http.StatusBadRequest, "charge_already_succeeded", StatusSucceeded},
		{"read after the refused cancellation", read, http.StatusOK, "", StatusSucceeded},
	}
	for _, step := range steps {
		code, out := step.act()
		got := out
		if step.wantCode != "" {
			got, _ = out["charge"].(map[string]any)
		}
		if code != step.want || out["code"] != nilIfEmpty(step.wantCode) ||
			(step.wantCharge != "" && (got["id"] != id || got["status"] != step.wantCharge)) {
			t.Fatalf("%s: %d %v, want %d %q with the charge %s", step.name, code, out, step.want, step.wantCode, step.wantCharge)
		}
	}
	code, out := refund(t, h, "late", id, chargeAmount)
	if code != http.StatusCreated || out["status"] != StatusSucceeded || out["charge"] != id || out["amount"] != float64(chargeAmount) {
		t.Fatalf("refund of the charge that succeeded after its cancellation: %d %v", code, out)
	}
}

func TestRefunds(t *testing.T) {
	h, pool := newAPI(t, Config{PendingDelay: time.Hour})
	tests := []struct {
		name     string
		outcome  card.Outcome
		prepare  string // "cancel", "due" or "cancel, due": done to the charge before the refund
		amount   int64
		want     int
		wantCode string
	}{
		{"whole charge", card.Approve, "", chargeAmount, http.StatusCreated, ""},
		{"part of the charge", card.Approve, "", 1, http.StatusCreated, ""},
		{"more than the charge", card.Approve, "", chargeAmount + 1, http.StatusBadRequest, "refund_exceeds_charge"},
		{"pending charge", card.Pending, "", 1, http.StatusBadRequest, "charge_not_refundable"},
		{"failed charge", card.Decline, "", 1, http.StatusBadRequest, "charge_not_refundable"},
		{"canceled charge", card.Pending, "cancel", 1, http.StatusBadRequest, "charge_not_refundable"},
		{"pending charge due to succeed", card.Pending, "due", chargeAmount, http.StatusCreated, ""},
		{"pending charge due to fail", card.PendingDecline, "due", 1, http.StatusBadRequest, "charge_not_refundable"},
		{"canceled charge, due", card.Pending, "cancel, due", 1, http.StatusBadRequest, "charge_not_refundable"},
		{"late charge, canceled", card.PendingLate, "cancel", 1, http.StatusBadRequest, "charge_not_refundable"},
		{"late charge, canceled and due to succeed", card.PendingLate, "cancel, due", chargeAmount, http.StatusCreated, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			id := charge(t, h, tt.outcome)
			if strings.Contains(tt.prepare, "cancel") {
				if code, out := cancel(t, h, id); code != http.StatusOK || out["status"] != StatusCanceled {
					t.Fatalf("cancel: %d %v", code, out)
				}
			}
			if strings.Contains(tt.prepare, "due") {
				makeDue(t, pool, "charges", id)
			}
			code, out := refund(t, h, "key-"+tt.name, id, tt.amount)
			if code != tt.want || out["code"] != nilIfEmpty(tt.wantCode) {
				t.Fatalf("got %d %v, want %d %q", code, out, tt.want, tt.wantCode)
			}
			if tt.want != http.StatusCreated {
				return
			}
			refundID, _ := out["id"].(string)
			if !strings.HasPrefix(refundID, "re_") || out["object"] != "refund" || out["charge"] != id ||
				out["amount"] != float64(tt.amount) || out["currency"] != "EUR" || out["status"] != StatusSucceeded ||
				out["created"] == nil || out["failure_code"] != nil {
				t.Fatalf("refund %v, want a succeeded refund of %d EUR on %s", out, tt.amount, id)
			}
			code, read := call(t, h, http.MethodGet, "/v1/refunds/"+refundID, sk, "", "")
			if code != http.StatusOK || read["id"] != refundID || read["charge"] != id || read["amount"] != float64(tt.amount) ||
				read["currency"] != "EUR" || read["status"] != StatusSucceeded {
				t.Fatalf("read refund: %d %v, want what the creation answered: %v", code, read, out)
			}
		})
	}
}

func TestRefundsAddUpToAtMostTheCharge(t *testing.T) {
	h, _ := newAPI(t, Config{})
	id := charge(t, h, card.Approve)
	steps := []struct {
		amount   int64
		want     int
		wantCode string
	}{
		{10000, http.StatusCreated, ""},
		{chargeAmount - 10000 + 1, http.StatusBadRequest, "refund_exceeds_charge"},
		{chargeAmount - 10000, http.StatusCreated, ""},
		{1, http.StatusBadRequest, "refund_exceeds_charge"},
	}
	for i, step := range steps {
		code, out := refund(t, h, "key-"+strconv.Itoa(i), id, step.amount)
		if code != step.want || out["code"] != nilIfEmpty(step.wantCode) {
			t.Fatalf("refund %d of %d: %d %v, want %d %q", i+1, step.amount, code, out, step.want, step.wantCode)
		}
	}
}

// Two refunds of one charge, each of which fits alone, are held at the last
// step before they are stored: by then both have read the refunds made so
// far, unless the first keeps the second from reading. Only one may pass.
func TestConcurrentRefundsCannotExceedTheCharge(t *testing.T) {
	h, pool := newAPI(t, Config{})
	ctx := context.Background()
	id := charge(t, h, card.Approve)
	const (
		callers = 2
		amount  = chargeAmount/2 + 1
	)
	// While this lock is held, refunds can be read but not inserted.
	hold, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hold.Rollback(ctx) }() // a no-op after the Rollback below
	if _, err := hold.Exec(ctx, `LOCK TABLE refunds IN SHARE MODE`); err != nil {
		t.Fatal(err)
	}
	codes := make(chan int, callers)
	for i := range callers {
		go func() {
			r := httptest.NewRequest(http.MethodPost, "/v1/refunds", strings.NewReader(refundBody(id, amount)))
			r.Header.Set("Authorization", "Bearer "+sk)
			r.Header.Set(idempotency.Header, idempotency.Quote("key-"+strconv.Itoa(i)))
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			codes <- w.Code
		}()
	}
	// Each caller ends up waiting for a lock: this one, or the other caller's.
	// The pool gives up on a lock after 2 seconds, so the wait here is shorter.
	deadline := time.Now().Add(time.Second)
	for waiting := 0; waiting < callers; {
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d refunds are waiting for a lock", waiting, callers)
		}
		if err := hold.QueryRow(ctx, `SELECT count(*) FROM pg_locks WHERE NOT granted`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
	}
	if err := hold.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	got := map[int]int{}
	for range callers {
		got[<-codes]++
	}
	if got[http.StatusCreated] != 1 || got[http.StatusBadRequest] != callers-1 {
		t.Fatalf("answers by status %v, want one 201 and %d 400", got, callers-1)
	}
	var refunded int64
	if err := pool.QueryRow(ctx, `SELECT sum(amount) FROM refunds WHERE charge_id = $1`, id).Scan(&refunded); err != nil {
		t.Fatal(err)
	}
	if refunded != amount {
		t.Fatalf("refunded %d of a charge of %d, want %d", refunded, chargeAmount, amount)
	}
}

func TestRefundOutcomes(t *testing.T) {
	h, pool := newAPI(t, Config{PendingDelay: time.Hour})
	tests := []struct {
		outcome        card.Outcome
		want           int
		wantStatus     string // at creation
		wantSettled    string // once its resolve time has passed
		wantSecond     int    // a second refund of the whole charge, sent before that
		wantSecondCode string
	}{
		{card.Approve, http.StatusCreated, StatusSucceeded, StatusSucceeded, http.StatusBadRequest, "refund_exceeds_charge"},
		// A pending refund holds its amount; a failed one gives it back.
		{card.RefundPending, http.StatusCreated, StatusPending, StatusSucceeded, http.StatusBadRequest, "refund_exceeds_charge"},
		{card.RefundFailed, http.StatusPaymentRequired, StatusFailed, StatusFailed, http.StatusPaymentRequired, "refund_failed"},
	}
	for _, tt := range tests {
		t.Run(string(tt.outcome), func(t *testing.T) {
			id := charge(t, h, tt.outcome)
			if _, got := call(t, h, http.MethodGet, "/v1/charges/"+id, sk, "", ""); got["status"] != StatusSucceeded {
				t.Fatalf("the charge is %v, want it approved at once", got["status"])
			}
			code, out := refund(t, h, "first-"+string(tt.outcome), id, chargeAmount)
			if code != tt.want {
				t.Fatalf("refund: %d %v, want %d", code, out, tt.want)
			}
			refundID, _ := out["id"].(string)
			var wantFailure any
			if tt.wantStatus == StatusFailed {
				refundID, _ = out["refund"].(string)
				wantFailure = refundFailureCode
				if out["code"] != "refund_failed" || out["failure_code"] != wantFailure {
					t.Fatalf("problem %v, want refund_failed with failure_code %s", out, wantFailure)
				}
			} else if out["status"] != tt.wantStatus {
				t.Fatalf("refund status %v, want %s", out["status"], tt.wantStatus)
			}
			read := func() map[string]any {
				_, got := call(t, h, http.MethodGet, "/v1/refunds/"+refundID, sk, "", "")
				return got
			}
			if got := read(); got["status"] != tt.wantStatus || got["failure_code"] != wantFailure || got["charge"] != id {
				t.Fatalf("read refund %v, want %s", got, tt.wantStatus)
			}
			if code, out := refund(t, h, "second-"+string(tt.outcome), id, chargeAmount); code != tt.wantSecond || out["code"] != tt.wantSecondCode {
				t.Fatalf("second refund: %d %v, want %d %s", code, out, tt.wantSecond, tt.wantSecondCode)
			}
			makeDue(t, pool, "refunds", refundID)
			if got := read(); got["status"] != tt.wantSettled {
				t.Fatalf("refund status %v once due, want %s", got["status"], tt.wantSettled)
			}
		})
	}
}

// A repeated refund request answers its first refund and returns no more
// money, with the HTTP idempotency record or, once that is gone, without it.
func TestRefundReplay(t *testing.T) {
	h, pool := newAPI(t, Config{})
	tests := []struct {
		outcome card.Outcome
		want    int
		member  string // where the answer carries the refund's ID
	}{
		{card.Approve, http.StatusCreated, "id"},
		{card.RefundFailed, http.StatusPaymentRequired, "refund"},
	}
	for _, tt := range tests {
		t.Run(string(tt.outcome), func(t *testing.T) {
			id, key := charge(t, h, tt.outcome), "key-"+string(tt.outcome)
			_, first := refund(t, h, key, id, chargeAmount)
			for _, lostRecord := range []bool{false, true} {
				if lostRecord {
					if _, err := pool.Exec(context.Background(), `DELETE FROM idempotency_keys`); err != nil {
						t.Fatal(err)
					}
				}
				code, replay := refund(t, h, key, id, chargeAmount)
				if code != tt.want || first[tt.member] == nil || replay[tt.member] != first[tt.member] {
					t.Fatalf("replay (HTTP record lost: %t): %d %v, want %d with the first refund %v", lostRecord, code, replay, tt.want, first[tt.member])
				}
			}
			var count int
			if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM refunds WHERE charge_id = $1`, id).Scan(&count); err != nil {
				t.Fatal(err)
			}
			if count != 1 {
				t.Fatalf("%d refunds stored, want 1", count)
			}
			if code, out := refund(t, h, key, id, 1); code != http.StatusUnprocessableEntity {
				t.Fatalf("same key, other amount: %d %v, want 422", code, out)
			}
		})
	}
}

func TestCancellationsAndRefundsAreCounted(t *testing.T) {
	h, _ := newAPI(t, Config{PendingDelay: time.Hour})
	// By how much the calls below move each counter.
	counters := map[*prometheus.CounterVec]map[string]float64{
		cancellations: {"canceled": 2, "already_canceled": 1, "charge_already_succeeded": 1, "charge_already_failed": 1, "charge_not_cancelable": 1},
		refunds:       {StatusSucceeded: 1, StatusPending: 1, StatusFailed: 1},
	}
	before := map[string]float64{}
	for family, labels := range counters {
		for label := range labels {
			before[label] = testutil.ToFloat64(family.WithLabelValues(label))
		}
	}

	pending := charge(t, h, card.Pending)
	cancel(t, h, pending)
	cancel(t, h, pending)
	cancel(t, h, charge(t, h, card.Decline))
	cancel(t, h, charge(t, h, card.PendingUncancelable))
	cancel(t, h, charge(t, h, card.PendingLate)) // canceled, like any charge that accepts it
	cancel(t, h, "ch_missing")                   // not counted: no such charge
	approved := charge(t, h, card.Approve)
	cancel(t, h, approved)
	refund(t, h, "r1", approved, 1)
	refund(t, h, "r1", approved, 1)            // not counted: a replay creates nothing
	refund(t, h, "r2", approved, chargeAmount) // not counted: refused
	refund(t, h, "r3", charge(t, h, card.RefundPending), 1)
	refund(t, h, "r4", charge(t, h, card.RefundFailed), 1)

	for family, labels := range counters {
		for label, want := range labels {
			if got := testutil.ToFloat64(family.WithLabelValues(label)) - before[label]; got != want {
				t.Errorf("the counter of %s grew by %v, want %v", label, got, want)
			}
		}
	}
}
