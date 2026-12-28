package payment

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/thiagogenez/labflow/libs/go/idempotency"
	"github.com/thiagogenez/labflow/libs/go/pgtest"
	"github.com/thiagogenez/labflow/services/payment-api/migrations"
)

// pspKey is the secret key the fake provider accepts, new on every run.
var pspKey = "sk_test_" + rand.Text()

// spans records every span the tests end, as the SDK every service installs
// would export them.
var spans = tracetest.NewSpanRecorder()

func TestMain(m *testing.M) {
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	os.Exit(pgtest.Main(m))
}

// The provider's routes, as the fake provider names them.
const (
	routeCharge    = "charge"
	routeGet       = "get"
	routeCancel    = "cancel"
	routeRefund    = "refund"
	routeGetRefund = "get refund"
)

// answer scripts one of the fake provider's routes.
type answer = func(http.ResponseWriter, *http.Request)

// fakeProvider stands in for the card payment provider: it serves the
// provider's routes, by their exact methods and paths, with scripted
// answers, and records how often each was called and the idempotency keys of
// the charges and of the refunds. A route without a script answers 501. It
// remembers every charge and refund its answers named, and fails the test
// when payment-api asks about another, or requests a refund that is not of a
// charge's whole amount.
type fakeProvider struct {
	t          *testing.T
	mux        *http.ServeMux
	mu         sync.Mutex
	answers    map[string]answer
	called     map[string]int
	keys       []string
	refundKeys []string
	charges    map[string]int64 // the amount of each charge named so far
	refunds    map[string]bool
}

func newFakeProvider(t *testing.T) *fakeProvider {
	f := &fakeProvider{t: t, mux: http.NewServeMux(), answers: map[string]answer{}, called: map[string]int{},
		charges: map[string]int64{}, refunds: map[string]bool{}}
	for pattern, route := range map[string]string{
		"POST /v1/charges":             routeCharge,
		"GET /v1/charges/{id}":         routeGet,
		"POST /v1/charges/{id}/cancel": routeCancel,
		"POST /v1/refunds":             routeRefund,
		"GET /v1/refunds/{id}":         routeGetRefund,
	} {
		f.mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) { f.serve(route, w, r) })
	}
	return f
}

func (f *fakeProvider) ServeHTTP(w http.ResponseWriter, r *http.Request) { f.mux.ServeHTTP(w, r) }

func (f *fakeProvider) serve(route string, w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	r.Body = io.NopCloser(bytes.NewReader(body)) // for the answer
	var req struct {
		Amount int64  `json:"amount"`
		Charge string `json:"charge"`
	}
	_ = json.Unmarshal(body, &req) // empty on the routes without a body
	id := r.PathValue("id")
	f.mu.Lock()
	answer := f.answers[route]
	f.called[route]++
	switch route {
	case routeCharge:
		f.keys = append(f.keys, r.Header.Get(idempotency.Header))
	case routeGet, routeCancel:
		if _, ok := f.charges[id]; !ok {
			f.t.Errorf("%s of the charge %q, which the provider never named", route, id)
		}
	case routeRefund:
		f.refundKeys = append(f.refundKeys, r.Header.Get(idempotency.Header))
		if amount, ok := f.charges[req.Charge]; !ok || req.Amount != amount {
			f.t.Errorf("refund of %d requested on the charge %q; the provider's charges are %v", req.Amount, req.Charge, f.charges)
		}
	case routeGetRefund:
		if !f.refunds[id] {
			f.t.Errorf("%s of the refund %q, which the provider never named", route, id)
		}
	}
	f.mu.Unlock()
	switch {
	case r.Header.Get("Authorization") != "Bearer "+pspKey:
		w.WriteHeader(http.StatusUnauthorized)
		return
	case answer == nil:
		w.WriteHeader(http.StatusNotImplemented)
		return
	}
	rec := httptest.NewRecorder()
	answer(rec, r)
	// The IDs an answer names, in a charge or refund object or in a problem.
	var named struct {
		ID     string `json:"id"`
		Charge string `json:"charge"`
		Refund string `json:"refund"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &named) // an answer that is not JSON names nothing
	f.mu.Lock()
	switch route {
	case routeCharge:
		f.charges[named.ID], f.charges[named.Charge] = req.Amount, req.Amount
	case routeRefund:
		f.refunds[named.ID], f.refunds[named.Refund] = true, true
	}
	f.mu.Unlock()
	for name, values := range rec.Header() {
		w.Header()[name] = values
	}
	w.WriteHeader(rec.Code)
	_, _ = w.Write(rec.Body.Bytes())
}

// issue makes the fake know a charge that a test stored without asking it.
func (f *fakeProvider) issue(chargeID string, amount int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.charges[chargeID] = amount
}

func (f *fakeProvider) script(charge, get answer) {
	f.on(routeCharge, charge)
	f.on(routeGet, get)
}

// on scripts one route.
func (f *fakeProvider) on(route string, a answer) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answers[route] = a
}

func (f *fakeProvider) chargeKeys() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.keys...)
}

func (f *fakeProvider) refundKeysSeen() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.refundKeys...)
}

// calls returns how often a route was called.
func (f *fakeProvider) calls(route string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.called[route]
}

// clock is the service's clock in tests, moved instead of waited on.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func (c *clock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t
}

func respond(status int, body string) answer {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

func delayed(d time.Duration, then answer) answer {
	return func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(d)
		then(w, r)
	}
}

// created answers a charge request with a charge of the ID and status that
// repeats the request's amount, currency and metadata, as the provider's
// does; each change then alters the charge.
func created(id, status string, changes ...func(charge map[string]any)) answer {
	return func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Amount   int64             `json:"amount"`
			Currency string            `json:"currency"`
			Metadata map[string]string `json:"metadata"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		charge := map[string]any{"id": id, "object": "charge", "amount": req.Amount, "currency": req.Currency,
			"status": status, "metadata": req.Metadata}
		for _, change := range changes {
			change(charge)
		}
		body, _ := json.Marshal(charge)
		respond(http.StatusCreated, string(body))(w, r)
	}
}

// with sets a member of a charge that created answers with.
func with(member string, value any) func(map[string]any) {
	return func(charge map[string]any) { charge[member] = value }
}

var chargeSeq atomic.Int64

// approved answers like a provider that charged the card, with a fresh charge ID.
func approved(w http.ResponseWriter, r *http.Request) {
	created("ch_"+strconv.FormatInt(chargeSeq.Add(1), 10), StatusSucceeded)(w, r)
}

var hang = delayed(200*time.Millisecond, approved)

type env struct {
	api      http.Handler
	svc      *Service
	provider *fakeProvider
	pool     *pgxpool.Pool
	clock    *clock
}

func newEnv(t *testing.T) env { return newEnvLogging(t, io.Discard) }

func newEnvLogging(t *testing.T, logs io.Writer) env {
	t.Helper()
	pool := pgtest.NewDatabase(t, migrations.All...)
	fake := newFakeProvider(t)
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	base, _ := url.Parse(srv.URL)
	log := slog.New(slog.NewJSONHandler(logs, nil))
	svc := NewService(NewStore(pool), NewProvider(base, pspKey, 50*time.Millisecond), log)
	// PostgreSQL keeps microseconds.
	clk := &clock{t: time.Now().Truncate(time.Microsecond)}
	svc.now = clk.now
	mux := http.NewServeMux()
	Register(mux, svc, idempotency.NewStore(pool, log), log)
	// Every request runs in a span, as behind libs/go/httpserver.
	traced := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, span := otel.Tracer("test").Start(r.Context(), "request")
		defer span.End()
		mux.ServeHTTP(w, r.WithContext(ctx))
	})
	return env{api: traced, svc: svc, provider: fake, pool: pool, clock: clk}
}

// ageAll makes every pending payment claimable by a resolver with a lease
// shorter than a minute.
func (e env) ageAll(t *testing.T) {
	t.Helper()
	if _, err := e.pool.Exec(context.Background(),
		`UPDATE payments SET updated_at = now() - interval '1 minute' WHERE status = 'pending'`); err != nil {
		t.Fatal(err)
	}
}

// resolve runs one bounded resolver pass, as RunResolver does.
func (e env) resolve(t *testing.T) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return e.svc.ResolvePending(ctx, 30*time.Second)
}

func orderID() string { return uuid.Must(uuid.NewV7()).String() }

func (e env) pay(t *testing.T, id string, amount int64) (int, map[string]any) {
	t.Helper()
	body := `{"order_id":"` + id + `","token":"tok_1","amount":` + strconv.FormatInt(amount, 10) + `,"currency":"EUR"}`
	r := httptest.NewRequest(http.MethodPost, "/v1/payments", strings.NewReader(body))
	r.Header.Set(idempotency.Header, idempotency.Quote(id))
	return e.do(t, r)
}

// forget drops the stored answer of the order's charge request, as when its
// 24 hours have passed, so the next request reaches the handler.
func (e env) forget(t *testing.T, id string) {
	t.Helper()
	e.exec(t, `DELETE FROM idempotency_keys WHERE key = $1`, id)
}

func (e env) status(t *testing.T, id string) string {
	t.Helper()
	_, out := e.do(t, httptest.NewRequest(http.MethodGet, "/v1/payments/"+id, nil))
	s, _ := out["status"].(string)
	return s
}

func (e env) do(t *testing.T, r *http.Request) (int, map[string]any) {
	t.Helper()
	w := httptest.NewRecorder()
	e.api.ServeHTTP(w, r)
	var out map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatalf("invalid JSON %q", w.Body)
	}
	return w.Code, out
}

func TestPay(t *testing.T) {
	tests := []struct {
		name       string
		charge     answer
		wantCode   int
		wantStatus string
	}{
		{"approved", approved, http.StatusCreated, StatusSucceeded},
		{"declined", respond(http.StatusPaymentRequired, `{"charge":"ch_2","code":"card_declined","decline_code":"insufficient_funds"}`), http.StatusPaymentRequired, StatusFailed},
		{"request rejected", respond(http.StatusBadRequest, `{"code":"invalid_token"}`), http.StatusPaymentRequired, StatusFailed},
		{"token spent by another order", respond(http.StatusBadRequest, `{"code":"token_already_used"}`), http.StatusPaymentRequired, StatusFailed},
		{"decline without details", respond(http.StatusPaymentRequired, `{}`), http.StatusAccepted, StatusPending},
		{"unknown 400 code", respond(http.StatusBadRequest, `{"code":"something_new"}`), http.StatusAccepted, StatusPending},
		{"contradictory decline", respond(http.StatusPaymentRequired, `{"charge":"ch_x","code":"rate_limited","decline_code":"x"}`), http.StatusAccepted, StatusPending},
		{"oversized response", created("ch_big", StatusSucceeded, with("padding", strings.Repeat(" ", maxResponseBytes))), http.StatusAccepted, StatusPending},
		{"pending at provider", created("ch_3", StatusPending), http.StatusAccepted, StatusPending},
		{"provider timeout", hang, http.StatusAccepted, StatusPending},
		{"provider error", respond(http.StatusInternalServerError, `{}`), http.StatusAccepted, StatusPending},
		{"provider busy", respond(http.StatusConflict, `{}`), http.StatusAccepted, StatusPending},
		{"success without a charge id", created("", StatusSucceeded), http.StatusAccepted, StatusPending},
		{"unknown charge status", created("ch_4", "cancelled"), http.StatusAccepted, StatusPending},
		{"cancelled at the provider", created("ch_4", "canceled"), http.StatusConflict, StatusCancelled},
		{"declined, as a problem that does not decode", respond(http.StatusPaymentRequired, `{"charge":"ch_2","code":"card_declined","decline_code":7}`), http.StatusAccepted, StatusPending},
		{"rejected, as a problem that does not decode", respond(http.StatusBadRequest, `{"code":"invalid_token","decline_code":7}`), http.StatusAccepted, StatusPending},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newEnv(t)
			e.provider.script(tt.charge, nil)
			id := orderID()
			code, out := e.pay(t, id, 13240)
			if code != tt.wantCode {
				t.Fatalf("status %d, want %d: %v", code, tt.wantCode, out)
			}
			if got := e.status(t, id); got != tt.wantStatus {
				t.Fatalf("stored status %q, want %q", got, tt.wantStatus)
			}
		})
	}
}

func TestResolverSettlesUnknownOutcomeWithTheSameKey(t *testing.T) {
	e := newEnv(t)
	e.provider.script(hang, nil)
	id := orderID()
	if code, _ := e.pay(t, id, 13240); code != http.StatusAccepted {
		t.Fatalf("first attempt: status %d, want 202", code)
	}

	e.provider.script(created("ch_9", StatusSucceeded), nil)
	e.ageAll(t)
	if n := e.resolve(t); n != 1 {
		t.Fatalf("ResolvePending tried %d payments, want 1", n)
	}
	if got := e.status(t, id); got != StatusSucceeded {
		t.Fatalf("status %q after resolving, want succeeded", got)
	}
	want := idempotency.Quote(id)
	if keys := e.provider.chargeKeys(); len(keys) != 2 || keys[0] != want || keys[1] != want {
		t.Fatalf("provider saw idempotency keys %v, want %s twice", keys, want)
	}
}

func TestResolverReadsPendingCharges(t *testing.T) {
	e := newEnv(t)
	e.provider.script(created("ch_5", StatusPending),
		respond(http.StatusOK, `{"id":"ch_5","status":"failed","failure_code":"insufficient_funds"}`))
	id := orderID()
	e.pay(t, id, 500)
	e.ageAll(t)
	e.resolve(t)
	if got := e.status(t, id); got != StatusFailed {
		t.Fatalf("status %q, want failed", got)
	}
	if n := len(e.provider.chargeKeys()); n != 1 {
		t.Fatalf("the resolver charged again (%d charges) instead of reading the charge", n)
	}
}

// Two resolvers sharing the queue settle every payment, each exactly once.
func TestConcurrentResolversChargeEachPaymentOnce(t *testing.T) {
	e := newEnv(t)
	e.provider.script(respond(http.StatusInternalServerError, `{}`), nil)
	const payments = 8
	want := map[string]bool{}
	for range payments {
		id := orderID()
		want[idempotency.Quote(id)] = true
		e.pay(t, id, 100)
	}
	e.ageAll(t)
	e.provider.script(delayed(20*time.Millisecond, approved), nil)

	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			<-start
			e.resolve(t)
		})
	}
	close(start)
	wg.Wait()

	seen := map[string]int{}
	for _, k := range e.provider.chargeKeys()[payments:] {
		seen[k]++
	}
	if len(seen) != payments {
		t.Fatalf("resolvers charged %d distinct payments, want %d", len(seen), payments)
	}
	for k, n := range seen {
		if !want[k] || n != 1 {
			t.Fatalf("payment %s was charged %d times by the resolvers", k, n)
		}
	}
	for k := range want {
		if got := e.status(t, strings.Trim(k, `"`)); got != StatusSucceeded {
			t.Fatalf("payment %s is %q after resolving, want succeeded", k, got)
		}
	}
}

func TestSettledPaymentIsNotChargedAgain(t *testing.T) {
	e := newEnv(t)
	e.provider.script(approved, nil)
	id := orderID()
	e.pay(t, id, 100)
	if code, _ := e.pay(t, id, 100); code != http.StatusCreated || len(e.provider.chargeKeys()) != 1 {
		t.Fatalf("repeat: status %d, %d charges", code, len(e.provider.chargeKeys()))
	}
}

// A charge request for an order that already has a payment with other
// details reuses the order's key for another request: 422, as the middleware
// answers while it still holds the first answer. Here it no longer does, and
// the refusal is not stored either, so the order's own request still gets
// its answer.
func TestOtherDetailsForAnOrderAreRefusedAndNotStored(t *testing.T) {
	e := newEnv(t)
	e.provider.script(approved, nil)
	id := orderID()
	e.pay(t, id, 100)
	e.forget(t, id)
	if code, _ := e.pay(t, id, 200); code != http.StatusUnprocessableEntity {
		t.Fatalf("same order, other amount: status %d, want 422", code)
	}
	if code, out := e.pay(t, id, 100); code != http.StatusCreated || out["amount"] != float64(100) || len(e.provider.chargeKeys()) != 1 {
		t.Fatalf("the order's own request afterwards: status %d %v, %d charges; want its 201", code, out, len(e.provider.chargeKeys()))
	}
}

// The key of a charge request is its order's ID (D51). Under any other, one
// key could come to stand for two orders, so the request is refused before
// anything is recorded or charged.
func TestPaymentKeyMustBeTheOrderID(t *testing.T) {
	e := newEnv(t)
	e.provider.script(approved, nil)
	id := orderID()
	r := httptest.NewRequest(http.MethodPost, "/v1/payments", strings.NewReader(`{"order_id":"`+id+`","token":"tok_1","amount":100,"currency":"EUR"}`))
	r.Header.Set(idempotency.Header, idempotency.Quote(orderID()))
	if code, out := e.do(t, r); code != http.StatusBadRequest || len(e.provider.chargeKeys()) != 0 {
		t.Fatalf("answered %d %v with %d charges, want 400 and none", code, out, len(e.provider.chargeKeys()))
	}
	if code, _ := e.do(t, httptest.NewRequest(http.MethodGet, "/v1/payments/"+id, nil)); code != http.StatusNotFound {
		t.Errorf("the refused request left a payment: GET answered %d", code)
	}
}

func TestValidation(t *testing.T) {
	e := newEnv(t)
	id := orderID()
	for name, body := range map[string]string{
		"bad order id":          `{"order_id":"42","token":"tok_1","amount":1,"currency":"EUR"}`,
		"urn order id":          `{"order_id":"urn:uuid:` + id + `","token":"tok_1","amount":1,"currency":"EUR"}`,
		"upper-case order id":   `{"order_id":"` + strings.ToUpper(id) + `","token":"tok_1","amount":1,"currency":"EUR"}`,
		"uuid v4 order id":      `{"order_id":"` + uuid.NewString() + `","token":"tok_1","amount":1,"currency":"EUR"}`,
		"zero amount":           `{"order_id":"` + id + `","token":"tok_1","amount":0,"currency":"EUR"}`,
		"huge amount":           `{"order_id":"` + id + `","token":"tok_1","amount":9007199254740992,"currency":"EUR"}`,
		"usd":                   `{"order_id":"` + id + `","token":"tok_1","amount":1,"currency":"USD"}`,
		"missing token":         `{"order_id":"` + id + `","amount":1,"currency":"EUR"}`,
		"control char in token": `{"order_id":"` + id + `","token":"tok\u0000","amount":1,"currency":"EUR"}`,
		"unknown field":         `{"order_id":"` + id + `","token":"tok_1","amount":1,"currency":"EUR","card":"4111"}`,
	} {
		t.Run(name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/v1/payments", strings.NewReader(body))
			r.Header.Set(idempotency.Header, idempotency.Quote(uuid.NewString()))
			if code, out := e.do(t, r); code != http.StatusBadRequest {
				t.Fatalf("status %d, want 400: %v", code, out)
			}
		})
	}
	if code, _ := e.do(t, httptest.NewRequest(http.MethodGet, "/v1/payments/urn:uuid:"+id, nil)); code != http.StatusBadRequest {
		t.Fatalf("GET with a URN: status %d, want 400", code)
	}
}

// What the provider names is bounded before it is stored, logged or
// returned, and the charge it answers a charge request with must be of the
// order, amount and currency sent: any other answer is malformed, the payment
// stays pending and no charge ID is stored.
func TestMalformedChargeAnswerSettlesNothing(t *testing.T) {
	decline := func(charge, code string) answer {
		return respond(http.StatusPaymentRequired, `{"charge":"`+charge+`","code":"card_declined","decline_code":"`+code+`"}`)
	}
	for name, charge := range map[string]answer{
		"a charge of another amount":            created("ch_6", StatusSucceeded, with("amount", 1)),
		"a charge in another currency":          created("ch_6", StatusSucceeded, with("currency", "USD")),
		"a charge of another order":             created("ch_6", StatusSucceeded, with("metadata", map[string]string{"order_id": orderID()})),
		"a charge without metadata":             created("ch_6", StatusPending, with("metadata", nil)),
		"a charge ID with other characters":     created("ch_6 <script>", StatusSucceeded),
		"a charge ID too long":                  created(strings.Repeat("c", 256), StatusPending),
		"a decline code with other characters":  decline("ch_6", "INSUFFICIENT FUNDS"),
		"a decline code too long":               decline("ch_6", strings.Repeat("x", 65)),
		"a declined charge ID with other chars": decline("ch_6 x", "insufficient_funds"),
	} {
		t.Run(name, func(t *testing.T) {
			var logs bytes.Buffer
			e := newEnvLogging(t, &logs)
			e.provider.script(charge, nil)
			id := orderID()
			if code, out := e.pay(t, id, 13240); code != http.StatusAccepted || out["status"] != StatusPending || out["provider_charge_id"] != nil {
				t.Fatalf("answered %d %v, want 202 pending without a charge ID", code, out)
			}
			if _, out := e.do(t, httptest.NewRequest(http.MethodGet, "/v1/payments/"+id, nil)); out["status"] != StatusPending || out["provider_charge_id"] != nil {
				t.Errorf("stored %v, want pending without a charge ID", out)
			}
			if strings.Contains(logs.String(), "ch_6") || strings.Contains(logs.String(), "INSUFFICIENT") {
				t.Errorf("the provider's values reached the logs: %s", logs.String())
			}
		})
	}
}

// Only a failed charge has a code. One that a succeeded charge carries is
// dropped unread: stored, a NUL in it would fail the write and leave a paid
// order pending for ever.
func TestSucceededChargesFailureCodeIsDropped(t *testing.T) {
	e := newEnv(t)
	e.provider.script(created("ch_7", StatusSucceeded, with("failure_code", "\x00<b>")), nil)
	id := orderID()
	if code, out := e.pay(t, id, 500); code != http.StatusCreated || out["status"] != StatusSucceeded {
		t.Fatalf("answered %d %v, want 201 succeeded", code, out)
	}
	if n := e.count(t, `SELECT count(*) FROM payments WHERE order_id = $1 AND status = 'succeeded' AND decline_code IS NULL`, id); n != 1 {
		t.Errorf("the succeeded payment was not stored without a code")
	}
}

// A failed charge needs its code, within bounds: the resolver's read of any
// other settles nothing.
func TestFailedChargeWithoutAUsableCodeStaysPending(t *testing.T) {
	for name, read := range map[string]string{
		"no code":                      `{"id":"ch_5","status":"failed"}`,
		"a code with other characters": `{"id":"ch_5","status":"failed","failure_code":"NOT A CODE"}`,
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			e.provider.script(created("ch_5", StatusPending), respond(http.StatusOK, read))
			id := orderID()
			e.pay(t, id, 500)
			e.ageAll(t)
			e.resolve(t)
			if got := e.status(t, id); got != StatusPending {
				t.Fatalf("status %q, want pending: a failure without a usable code is malformed", got)
			}
		})
	}
}

// The resolver starts no round once shutdown has begun: neither the one it
// was measuring the backlog for, nor another when a tick fired during the
// round in progress and is ready together with the end of the context.
func TestResolverStartsNoRoundOnceShutdownHasBegun(t *testing.T) {
	e := newEnv(t)
	const interval = 5 * time.Millisecond
	// The clock is read once to measure the backlog and once by the claim of
	// the cancelled charges' reads, with nothing due. The refunds' claim reads
	// nothing: a round this short has no room for a call to the provider.
	for name, tt := range map[string]struct{ shutDownAtRead, wantReads int32 }{
		"while measuring the backlog": {shutDownAtRead: 1, wantReads: 1},
		"during the round":            {shutDownAtRead: 2, wantReads: 2},
	} {
		t.Run(name, func(t *testing.T) {
			// Without the checks, each run starts a round half of the time.
			for run := range 20 {
				ctx, shutDown := context.WithCancel(t.Context())
				var reads atomic.Int32
				e.svc.now = func() time.Time {
					if reads.Add(1) == tt.shutDownAtRead {
						shutDown()
						time.Sleep(3 * interval) // the next tick fires meanwhile
					}
					return e.clock.now()
				}
				e.svc.RunResolver(ctx, interval)
				if got := reads.Load(); got != tt.wantReads {
					t.Fatalf("run %d: the clock was read %d times, want %d: a round started after shutdown began", run+1, got, tt.wantReads)
				}
			}
		})
	}
}

func TestProviderContentStaysOutOfLogs(t *testing.T) {
	var logs bytes.Buffer
	e := newEnvLogging(t, &logs)
	e.provider.script(respond(http.StatusBadRequest, `{"code":"MARKER-FROM-UPSTREAM"}`), nil)
	e.pay(t, orderID(), 100)
	if strings.Contains(logs.String(), "MARKER-FROM-UPSTREAM") {
		t.Fatalf("provider content reached the logs: %s", logs.String())
	}
}
