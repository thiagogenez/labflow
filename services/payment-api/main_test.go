package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/thiagogenez/labflow/libs/go/pgtest"
	"github.com/thiagogenez/labflow/libs/go/postgres"
	"github.com/thiagogenez/labflow/services/payment-api/migrations"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }

// configure sets a valid configuration for the database at dsn and the
// provider at pspURL, with every secret in a file. The broker is never
// reached: an empty outbox publishes nothing.
func configure(t *testing.T, dsn, pspURL string) {
	t.Helper()
	db, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	password, _ := db.User.Password()
	db.User = url.User(db.User.Username())
	dir := t.TempDir()
	for name, value := range map[string]string{"db": password, "psp": "sk_test", "rabbitmq": "unused"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for name, value := range map[string]string{
		"HTTP_ADDR":              "127.0.0.1:0",
		"SHUTDOWN_DELAY":         "1ms",
		"LOG_LEVEL":              "error",
		"OTEL_TRACES_EXPORTER":   "none",
		"DATABASE_URL":           db.String(),
		"DATABASE_PASSWORD_FILE": filepath.Join(dir, "db"),
		"PSP_BASE_URL":           pspURL,
		"PSP_SECRET_KEY_FILE":    filepath.Join(dir, "psp"),
		"BROKER":                 "rabbitmq",
		"RABBITMQ_URL":           "amqp://payment-api@127.0.0.1:1/labflow",
		"RABBITMQ_PASSWORD_FILE": filepath.Join(dir, "rabbitmq"),
	} {
		t.Setenv(name, value)
	}
}

// Shutdown waits for the resolver's round in progress: a charge the provider
// is still answering when the signal comes is recorded before serve returns
// and the pool closes.
func TestShutdownWaitsForTheResolversRound(t *testing.T) {
	asked, release := make(chan struct{}), make(chan struct{})
	var askedOnce, releaseOnce sync.Once
	id := uuid.Must(uuid.NewV7()).String()
	// The stand-in for the provider holds the charge until released.
	psp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		askedOnce.Do(func() { close(asked) })
		<-release
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"id":"ch_1","amount":100,"currency":"EUR","status":"succeeded","metadata":{"order_id":"`+id+`"}}`)
	}))
	t.Cleanup(psp.Close)
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) }) // before the server closes: it waits for its handlers

	dsn := pgtest.NewDSN(t)
	if err := postgres.Migrate(t.Context(), dsn, slog.New(slog.DiscardHandler), migrations.All...); err != nil {
		t.Fatal(err)
	}
	pool, err := postgres.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	// A pending payment of unknown outcome, old enough for the resolver.
	if _, err := pool.Exec(t.Context(), `INSERT INTO payments (order_id, token, amount, currency, status, updated_at)
		VALUES ($1, 'tok_1', 100, 'EUR', 'pending', now() - interval '1 minute')`, id); err != nil {
		t.Fatal(err)
	}

	configure(t, dsn, psp.URL)
	t.Setenv("RESOLVE_INTERVAL", "2s")
	t.Setenv("PSP_TIMEOUT", "1s") // the charge is held for 300 ms below
	ctx, sigterm := context.WithCancel(t.Context())
	defer sigterm()
	done := make(chan error, 1)
	go func() { done <- serve(ctx) }()
	select {
	case <-asked:
	case err := <-done:
		t.Fatalf("serve returned before the resolver ran: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("the resolver did not ask the provider within 30 s")
	}

	sigterm()
	select {
	case err := <-done:
		t.Fatalf("serve returned (%v) while the resolver's round was in progress", err)
	case <-time.After(300 * time.Millisecond):
	}
	releaseOnce.Do(func() { close(release) })
	if err := <-done; err != nil {
		t.Fatalf("serve: %v", err)
	}
	var status string
	if err := pool.QueryRow(t.Context(), `SELECT status FROM payments WHERE order_id = $1`, id).Scan(&status); err != nil || status != "succeeded" {
		t.Fatalf("payment %q, %v after shutdown; want succeeded, as the provider answered", status, err)
	}
}

// Shutdown waits for a round, which lasts up to RESOLVE_INTERVAL: a longer
// interval than the shutdown takes is refused at startup.
func TestServeRejectsAResolveIntervalBeyondTheShutdown(t *testing.T) {
	configure(t, "postgres://payment_app:pw@unused/payment", "http://unused")
	t.Setenv("RESOLVE_INTERVAL", "21s") // SHUTDOWN_DELAY is 1 ms here and SHUTDOWN_TIMEOUT 20 s
	err := serve(t.Context())
	if err == nil || !strings.Contains(err.Error(), "RESOLVE_INTERVAL") {
		t.Fatalf("serve with RESOLVE_INTERVAL=21s: %v, want a configuration error", err)
	}
}

// A round cuts its provider calls short when it ends, and a refund request
// cut short does not count as unanswered: an interval that leaves no room
// for a provider call to time out inside a round is refused at startup.
func TestServeRejectsAResolveIntervalShorterThanTwoProviderTimeouts(t *testing.T) {
	configure(t, "postgres://payment_app:pw@unused/payment", "http://unused")
	t.Setenv("RESOLVE_INTERVAL", "5s")
	t.Setenv("PSP_TIMEOUT", "3s")
	err := serve(t.Context())
	if err == nil || !strings.Contains(err.Error(), "RESOLVE_INTERVAL must be at least twice PSP_TIMEOUT") {
		t.Fatalf("serve with RESOLVE_INTERVAL=5s and PSP_TIMEOUT=3s: %v, want a configuration error", err)
	}
}

// watch-charge is the way out for an abandoned watch: it has the charge of a
// cancelled payment read again and prints one line.
func TestWatchChargeCommand(t *testing.T) {
	dsn := pgtest.NewDSN(t)
	if err := postgres.Migrate(t.Context(), dsn, slog.New(slog.DiscardHandler), migrations.All...); err != nil {
		t.Fatal(err)
	}
	pool, err := postgres.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	id := uuid.Must(uuid.NewV7()).String()
	if _, err := pool.Exec(t.Context(), `INSERT INTO payments (order_id, token, amount, currency, status, psp_charge_id, cancelled_at)
		VALUES ($1, 'tok_1', 13240, 'EUR', 'cancelled', 'ch_1', now() - interval '3 days')`, id); err != nil {
		t.Fatal(err)
	}
	configure(t, dsn, "http://unused")
	var out bytes.Buffer
	if err := run(t.Context(), []string{"watch-charge", id}, &out); err != nil ||
		!strings.HasPrefix(out.String(), "watching the charge of order "+id+" again") || strings.Count(out.String(), "\n") != 1 {
		t.Fatalf("printed %q, error %v; want one line", out.String(), err)
	}
	// Due by the process's clock, which the command wrote and the resolver
	// reads: the database's clock may differ.
	var due bool
	if err := pool.QueryRow(t.Context(), `SELECT late_check_at <= $2 FROM payments WHERE order_id = $1`, id, time.Now()).Scan(&due); err != nil || !due {
		t.Fatalf("the charge is not due for a read (%v)", err)
	}
	out.Reset()
	if err := run(t.Context(), []string{"watch-charge"}, &out); err == nil || !strings.Contains(err.Error(), "usage: payment-api watch-charge <order ID>") || out.Len() != 0 {
		t.Fatalf("without an order ID: printed %q, error %v", out.String(), err)
	}
}

// confirm-refund is the way out for a refund that needs attention: it
// confirms the order's refund, writes its event and prints one line; run
// again it does nothing and says so, and an order without such a refund is
// an error.
func TestConfirmRefundCommand(t *testing.T) {
	dsn := pgtest.NewDSN(t)
	if err := postgres.Migrate(t.Context(), dsn, slog.New(slog.DiscardHandler), migrations.All...); err != nil {
		t.Fatal(err)
	}
	pool, err := postgres.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	// A cancelled payment whose late charge the provider refused to refund.
	id := uuid.Must(uuid.NewV7()).String()
	if _, err := pool.Exec(t.Context(), `WITH p AS (
			INSERT INTO payments (order_id, token, amount, currency, status, psp_charge_id, cancelled_at, cancel_traceparent)
			VALUES ($1, 'tok_1', 13240, 'EUR', 'cancelled', 'ch_1', now(), '00-4bf92f3577b34da6a3ce929d0e0e4736-7a085853722dc6d2-01'))
		INSERT INTO late_charge_refunds (order_id, amount, status, failure_code, created_at)
		VALUES ($1, 13240, 'needs_attention', 'expired_or_canceled_card', now())`, id); err != nil {
		t.Fatal(err)
	}
	configure(t, dsn, "http://unused")
	state := func() (status string, events int) {
		t.Helper()
		if err := pool.QueryRow(t.Context(), `SELECT status, (SELECT count(*) FROM outbox WHERE aggregateid = $1
			AND type = 'labflow.payment.late_charge_refunded.v1' AND payload->>'traceparent' LIKE '00-4bf92f3577b34da6a3ce929d0e0e4736-%')
			FROM late_charge_refunds WHERE order_id = $1::uuid`, id).Scan(&status, &events); err != nil {
			t.Fatal(err)
		}
		return status, events
	}

	steps := []struct {
		name     string
		args     []string
		wantLine string // the start of the one line printed
		wantErr  string
	}{
		{name: "first run", args: []string{"confirm-refund", id},
			wantLine: "confirmed the refund of order " + id + " (13240 EUR in minor units, was needs_attention) and wrote event "},
		{name: "again", args: []string{"confirm-refund", id}, wantLine: "the refund of order " + id + " was already confirmed: nothing done"},
		{name: "an order without a refund", args: []string{"confirm-refund", "0190aa52-7a3c-7e41-9d6b-5d2c3a1b9f00"},
			wantErr: "order 0190aa52-7a3c-7e41-9d6b-5d2c3a1b9f00 has no refund of a late charge"},
		{name: "no order ID", args: []string{"confirm-refund"}, wantErr: "usage: payment-api confirm-refund <order ID>"},
	}
	for _, step := range steps {
		var out bytes.Buffer
		err := run(t.Context(), step.args, &out)
		if step.wantErr != "" {
			if err == nil || !strings.Contains(err.Error(), step.wantErr) || out.Len() != 0 {
				t.Fatalf("%s: printed %q, error %v; want the error %q", step.name, out.String(), err, step.wantErr)
			}
		} else if err != nil || !strings.HasPrefix(out.String(), step.wantLine) || strings.Count(out.String(), "\n") != 1 || !strings.HasSuffix(out.String(), "\n") {
			t.Fatalf("%s: printed %q, error %v; want one line starting %q", step.name, out.String(), err, step.wantLine)
		}
		// From the first run on: confirmed, with its one event in the cancellation's trace.
		if status, events := state(); status != "confirmed" || events != 1 {
			t.Fatalf("%s: refund %s with %d events, want confirmed with 1", step.name, status, events)
		}
	}
}
