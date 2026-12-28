package idempotency_test

import (
	"context"
	"encoding/hex"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thiagogenez/labflow/libs/go/idempotency"
	"github.com/thiagogenez/labflow/libs/go/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }

// handler echoes the body and counts how often it really ran.
type handler struct {
	calls   atomic.Int32
	status  atomic.Int32
	release chan struct{}
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	n := h.calls.Add(1)
	if h.release != nil {
		<-h.release
	}
	body, _ := io.ReadAll(r.Body)
	w.Header().Set("Content-Type", "text/plain")
	if s := h.status.Load(); s != 0 {
		w.WriteHeader(int(s))
	} else {
		w.WriteHeader(http.StatusCreated)
	}
	_, _ = io.WriteString(w, string(body)+" #"+string(rune('0'+n)))
}

func newStore(t *testing.T) *idempotency.Store {
	pool := pgtest.NewDatabase(t, idempotency.Migration)
	return idempotency.NewStore(pool, slog.New(slog.DiscardHandler))
}

func send(h http.Handler, key, body string) *httptest.ResponseRecorder {
	return sendCtx(context.Background(), h, key, body)
}

// sendCtx sends a request whose context is ctx, which libs/go/httpserver
// gives a deadline.
func sendCtx(ctx context.Context, h http.Handler, key, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/v1/things", strings.NewReader(body)).WithContext(ctx)
	if key != "" {
		r.Header.Set(idempotency.Header, idempotency.Quote(key))
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestReplayAndValidation(t *testing.T) {
	inner := &handler{}
	h := newStore(t).Middleware(inner)

	steps := []struct {
		name, key, body string
		wantStatus      int
		wantBody        string
		wantReplayed    bool
		wantCalls       int32
	}{
		{"missing key", "", "a", http.StatusBadRequest, "", false, 0},
		{"key too long", strings.Repeat("k", 256), "a", http.StatusBadRequest, "", false, 0},
		{"first request runs", "k1", "a", http.StatusCreated, "a #1", false, 1},
		{"retry replays", "k1", "a", http.StatusCreated, "a #1", true, 1},
		{"same key, other body", "k1", "b", http.StatusUnprocessableEntity, "", false, 1},
		{"new key runs", "k2", "a", http.StatusCreated, "a #2", false, 2},
	}
	for _, s := range steps {
		w := send(h, s.key, s.body)
		if w.Code != s.wantStatus {
			t.Fatalf("%s: status %d, want %d (%s)", s.name, w.Code, s.wantStatus, w.Body)
		}
		if s.wantBody != "" && w.Body.String() != s.wantBody {
			t.Fatalf("%s: body %q, want %q", s.name, w.Body, s.wantBody)
		}
		if got := w.Header().Get("Idempotent-Replayed") == "true"; got != s.wantReplayed {
			t.Fatalf("%s: replayed %v, want %v", s.name, got, s.wantReplayed)
		}
		if got := inner.calls.Load(); got != s.wantCalls {
			t.Fatalf("%s: handler ran %d times, want %d", s.name, got, s.wantCalls)
		}
	}
}

func TestInFlightRetryGetsConflict(t *testing.T) {
	inner := &handler{release: make(chan struct{})}
	h := newStore(t).Middleware(inner)

	done := make(chan *httptest.ResponseRecorder)
	go func() { done <- send(h, "k", "a") }()
	waitFor(t, func() bool { return inner.calls.Load() == 1 })

	if w := send(h, "k", "a"); w.Code != http.StatusConflict || w.Header().Get("Retry-After") == "" {
		t.Fatalf("in-flight retry: status %d, Retry-After %q", w.Code, w.Header().Get("Retry-After"))
	}
	close(inner.release)
	if w := <-done; w.Code != http.StatusCreated {
		t.Fatalf("first request: status %d", w.Code)
	}
}

func TestServerErrorReleasesKey(t *testing.T) {
	inner := &handler{}
	inner.status.Store(http.StatusServiceUnavailable)
	h := newStore(t).Middleware(inner)

	if w := send(h, "k", "a"); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("first: status %d", w.Code)
	}
	inner.status.Store(0)
	if w := send(h, "k", "a"); w.Code != http.StatusCreated || inner.calls.Load() != 2 {
		t.Fatalf("retry after 503: status %d, calls %d", w.Code, inner.calls.Load())
	}
}

func TestExpiredLeaseIsTakenOver(t *testing.T) {
	inner := &handler{release: make(chan struct{})}
	store := newStore(t)
	store.Lease = 50 * time.Millisecond
	h := store.Middleware(inner)

	first := make(chan *httptest.ResponseRecorder)
	go func() { first <- send(h, "k", "a") }()
	waitFor(t, func() bool { return inner.calls.Load() == 1 })
	time.Sleep(100 * time.Millisecond)

	second := make(chan *httptest.ResponseRecorder)
	go func() { second <- send(h, "k", "a") }()
	waitFor(t, func() bool { return inner.calls.Load() == 2 })
	close(inner.release)
	w1, w2 := <-first, <-second
	if w1.Code != http.StatusCreated || w2.Code != http.StatusCreated {
		t.Fatalf("statuses %d and %d", w1.Code, w2.Code)
	}

	// Whichever finished first, the stored outcome is the successor's: the
	// request that lost its lease cannot overwrite it.
	if w := send(h, "k", "a"); w.Body.String() != w2.Body.String() {
		t.Fatalf("replayed %q, want the successor's %q", w.Body, w2.Body)
	}
}

func TestLateServerErrorKeepsSuccessorsOutcome(t *testing.T) {
	store := newStore(t)
	store.Lease = 50 * time.Millisecond
	var calls atomic.Int32
	release := make(chan struct{})
	h := store.Middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			<-release // the first request overruns its lease, then fails
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusCreated)
	}))

	first := make(chan *httptest.ResponseRecorder)
	go func() { first <- send(h, "k", "a") }()
	waitFor(t, func() bool { return calls.Load() == 1 })
	time.Sleep(100 * time.Millisecond)
	if w := send(h, "k", "a"); w.Code != http.StatusCreated {
		t.Fatalf("successor: status %d", w.Code)
	}
	close(release)
	if w := <-first; w.Code != http.StatusServiceUnavailable {
		t.Fatalf("late first request: status %d", w.Code)
	}
	if w := send(h, "k", "a"); w.Code != http.StatusCreated || w.Header().Get("Idempotent-Replayed") != "true" {
		t.Fatalf("after the late 503: status %d, replayed %q", w.Code, w.Header().Get("Idempotent-Replayed"))
	}
}

func TestKeyHeaderFormat(t *testing.T) {
	h := newStore(t).Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, idempotency.KeyFrom(r.Context()))
	}))
	tests := []struct {
		name    string
		values  []string
		want    int
		wantKey string
	}{
		{"structured string", []string{`"abc-123"`}, http.StatusOK, "abc-123"},
		{"escaped quote", []string{`"a\"b"`}, http.StatusOK, `a"b`},
		{"string with parameters", []string{`"abc";p=1`}, http.StatusOK, "abc"},
		{"parameter value with a comma", []string{`"comma";note="a,b"`}, http.StatusOK, "comma"},
		{"parameters of every type", []string{`"every"; a;b=?0;c=-1.5;d=tok/en;e=:aGk=:;f=@1659578233;g=%"f%c3%bc"`}, http.StatusOK, "every"},
		{"parameter without a key", []string{`"abc";=1`}, http.StatusBadRequest, ""},
		{"parameter key in upper case", []string{`"abc";P=1`}, http.StatusBadRequest, ""},
		{"parameter without its value", []string{`"abc";p=`}, http.StatusBadRequest, ""},
		{"unterminated parameter value", []string{`"abc";note="a`}, http.StatusBadRequest, ""},
		{"nothing after the semicolon", []string{`"abc";`}, http.StatusBadRequest, ""},
		{"text after the string", []string{`"abc" x`}, http.StatusBadRequest, ""},
		{"token with parameters", []string{`abc;p=1`}, http.StatusBadRequest, ""},
		{"display string", []string{`%"abc"`}, http.StatusBadRequest, ""},
		{"inner list", []string{`"a", "b"`}, http.StatusBadRequest, ""},
		{"bare value", []string{"0190aa52-7a3c-7e41-9d6b-5d2c3a1b9f00"}, http.StatusOK, "0190aa52-7a3c-7e41-9d6b-5d2c3a1b9f00"},
		{"missing", nil, http.StatusBadRequest, ""},
		{"two fields", []string{`"a"`, `"b"`}, http.StatusBadRequest, ""},
		{"empty string", []string{`""`}, http.StatusBadRequest, ""},
		{"unterminated", []string{`"abc`}, http.StatusBadRequest, ""},
		{"bad escape", []string{`"a\nb"`}, http.StatusBadRequest, ""},
		{"space in bare value", []string{"a b"}, http.StatusBadRequest, ""},
		{"too long", []string{`"` + strings.Repeat("k", 256) + `"`}, http.StatusBadRequest, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/v1/things", strings.NewReader(tt.name))
			for _, v := range tt.values {
				r.Header.Add(idempotency.Header, v)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != tt.want || (tt.wantKey != "" && w.Body.String() != tt.wantKey) {
				t.Fatalf("status %d body %q, want %d %q", w.Code, w.Body, tt.want, tt.wantKey)
			}
		})
	}
}

// A handler with its own record of a key, which outlives the 24 hours here,
// answers 422 to a different request with that key. The answer must not take
// the key over: its own request still gets its result (labflow-platform#28).
func TestHandlers422LeavesTheKeyToItsOwnRequest(t *testing.T) {
	pool := pgtest.NewDatabase(t, idempotency.Migration)
	used := map[string]string{} // the handler's record: the body each key came with
	h := idempotency.NewStore(pool, slog.New(slog.DiscardHandler)).Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		key := idempotency.KeyFrom(r.Context())
		if first, ok := used[key]; ok && first != string(body) {
			w.WriteHeader(http.StatusUnprocessableEntity)
			return
		}
		used[key] = string(body)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write(body)
	}))
	if w := send(h, "k", "original"); w.Code != http.StatusCreated {
		t.Fatalf("first request: status %d", w.Code)
	}
	// The HTTP record expires; the handler's record stays.
	if _, err := pool.Exec(t.Context(), `DELETE FROM idempotency_keys`); err != nil {
		t.Fatal(err)
	}
	steps := []struct {
		name, body string
		want       int
	}{
		{"another request with the key", "other", http.StatusUnprocessableEntity},
		{"the key's own request", "original", http.StatusCreated},
		{"the other request again", "other", http.StatusUnprocessableEntity},
		{"the key's own request again", "original", http.StatusCreated},
	}
	for _, s := range steps {
		if w := send(h, "k", s.body); w.Code != s.want || (s.want == http.StatusCreated && w.Body.String() != s.body) {
			t.Fatalf("%s: status %d body %q, want %d", s.name, w.Code, w.Body, s.want)
		}
	}
}

// Once the key is claimed, the handler's work goes on when the client leaves
// and ends before the request's deadline, which leaves time to store the
// outcome by it (labflow-platform#28).
func TestHandlerKeepsTheRequestsDeadlineWithoutTheClient(t *testing.T) {
	deadline := time.Now().Add(time.Minute)
	ctx, clientLeaves := context.WithDeadline(context.Background(), deadline)
	defer clientLeaves()
	var (
		handlerDeadline time.Time
		handlerErr      error
	)
	h := newStore(t).Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clientLeaves()
		handlerDeadline, _ = r.Context().Deadline()
		handlerErr = r.Context().Err()
		w.WriteHeader(http.StatusCreated)
	}))
	sendCtx(ctx, h, "k", "a")
	if handlerErr != nil {
		t.Fatalf("the handler's context ended with the client: %v", handlerErr)
	}
	if handlerDeadline.IsZero() || !handlerDeadline.Before(deadline) {
		t.Fatalf("handler deadline %v, want one before the request's %v", handlerDeadline, deadline)
	}
	if w := send(h, "k", "a"); w.Code != http.StatusCreated || w.Header().Get("Idempotent-Replayed") != "true" {
		t.Fatalf("after the client left: status %d, replayed %q, want the stored 201", w.Code, w.Header().Get("Idempotent-Replayed"))
	}
}

// Storing the outcome gets no limit of its own: a handler that overruns the
// request's deadline leaves no time for it, and the key stays claimed until
// its lease ends (labflow-platform#28).
func TestNothingIsStoredAfterTheRequestsDeadline(t *testing.T) {
	store := newStore(t) // before the deadline starts: creating a database takes a while
	deadline := time.Now().Add(500 * time.Millisecond)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	h := store.Middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(time.Until(deadline) + 50*time.Millisecond) // it ignores its context
		w.WriteHeader(http.StatusCreated)
	}))
	if w := sendCtx(ctx, h, "k", "a"); w.Code != http.StatusCreated {
		t.Fatalf("overrunning request: status %d (%s)", w.Code, w.Body)
	}
	if w := send(h, "k", "a"); w.Code != http.StatusConflict {
		t.Fatalf("retry after the overrun: status %d, want 409: the outcome was stored after the deadline", w.Code)
	}
}

// A 400 is not stored: a request that fails validation holds no result worth
// replaying, and stored it would turn the key's own request away with 422
// for 24 hours (labflow-platform#28).
func TestHandlers400LeavesTheKeyToItsOwnRequest(t *testing.T) {
	inner := &handler{}
	h := newStore(t).Middleware(inner)
	inner.status.Store(http.StatusBadRequest)
	if w := send(h, "k", "invalid"); w.Code != http.StatusBadRequest {
		t.Fatalf("invalid request: status %d", w.Code)
	}
	inner.status.Store(0)
	if w := send(h, "k", "valid"); w.Code != http.StatusCreated || w.Body.String() != "valid #2" {
		t.Fatalf("the key's own request after the 400: status %d body %q, want 201", w.Code, w.Body)
	}
	if w := send(h, "k", "valid"); w.Code != http.StatusCreated || w.Header().Get("Idempotent-Replayed") != "true" {
		t.Fatalf("its retry: status %d, replayed %q, want the stored 201", w.Code, w.Header().Get("Idempotent-Replayed"))
	}
}

// A request the handler refuses may fail to let its key go: its deadline
// passed, or the process died. The key then stays claimed under the refused
// request's fingerprint, with no answer stored. Another request with the key
// waits out the lease with 409, then takes the key over
// (labflow-platform#28).
func TestRefusedRequestThatKeptItsKeyIsTakenOverAfterItsLease(t *testing.T) {
	pool := pgtest.NewDatabase(t, idempotency.Migration)
	inner := &handler{}
	store := idempotency.NewStore(pool, slog.New(slog.DiscardHandler))
	h := store.Middleware(inner)
	deadline := time.Now().Add(200 * time.Millisecond)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	inner.status.Store(http.StatusBadRequest)
	refused := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(time.Until(deadline) + 50*time.Millisecond) // past the deadline: the key cannot be released
		inner.ServeHTTP(w, r)
	})
	if w := sendCtx(ctx, store.Middleware(refused), "k", "invalid"); w.Code != http.StatusBadRequest {
		t.Fatalf("refused request: status %d", w.Code)
	}
	inner.status.Store(0)
	if w := send(h, "k", "valid"); w.Code != http.StatusConflict || w.Header().Get("Retry-After") == "" {
		t.Fatalf("another request inside the lease: status %d, Retry-After %q; want 409 with Retry-After", w.Code, w.Header().Get("Retry-After"))
	}
	// The lease ended long ago: the janitor is about to delete the row.
	if _, err := pool.Exec(t.Context(), `UPDATE idempotency_keys SET locked_until = now() - interval '1 second', created_at = now() - interval '25 hours'`); err != nil {
		t.Fatal(err)
	}
	if w := send(h, "k", "valid"); w.Code != http.StatusCreated || w.Body.String() != "valid #2" {
		t.Fatalf("another request after the lease: status %d body %q, want 201", w.Code, w.Body)
	}
	var fresh bool
	if err := pool.QueryRow(t.Context(), `SELECT created_at > now() - interval '1 minute' FROM idempotency_keys WHERE key = 'k'`).Scan(&fresh); err != nil || !fresh {
		t.Fatalf("the key taken over kept its old age (%v): the janitor would delete it under its new request", err)
	}
	// The key now belongs to the request that took it over.
	if w := send(h, "k", "valid"); w.Code != http.StatusCreated || w.Header().Get("Idempotent-Replayed") != "true" {
		t.Fatalf("its retry: status %d, replayed %q, want the stored 201", w.Code, w.Header().Get("Idempotent-Replayed"))
	}
	if w := send(h, "k", "invalid"); w.Code != http.StatusUnprocessableEntity {
		t.Fatalf("the refused request again: status %d, want 422", w.Code)
	}
}

// Quote writes a Structured Field String, which parseKey reads back; a key
// that has no such form is not sent as another key.
func TestQuote(t *testing.T) {
	for key, want := range map[string]string{
		"abc-123":   `"abc-123"`,
		`a"b\c`:     `"a\"b\\c"`,
		"caf\u00e9": "",
		"a\nb":      "",
	} {
		if got := idempotency.Quote(key); got != want {
			t.Errorf("Quote(%q) = %q, want %q", key, got, want)
		}
	}
	// The server refuses the empty value like a missing key.
	h := newStore(t).Middleware(&handler{})
	if w := send(h, "caf\u00e9", "a"); w.Code != http.StatusBadRequest {
		t.Fatalf("a key without a String form: status %d, want 400", w.Code)
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met within 5s")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A handler sees the fingerprint Middleware compares requests by: the same
// method, path and body bytes give the same fingerprint, and any byte differs.
func TestFingerprintFrom(t *testing.T) {
	h := newStore(t).Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, hex.EncodeToString(idempotency.FingerprintFrom(r.Context())))
	}))
	a, b, c := send(h, "k1", `{"a":1}`), send(h, "k2", `{"a":1}`), send(h, "k3", "{\"a\":1}\n")
	if a.Body.Len() != 64 || a.Body.String() != b.Body.String() || a.Body.String() == c.Body.String() {
		t.Fatalf("fingerprints %q %q %q: want equal for equal bytes, different otherwise", a.Body, b.Body, c.Body)
	}
}
