package main

import (
	"encoding/base64"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thiagogenez/labflow/libs/go/pgtest"
	"github.com/thiagogenez/labflow/libs/go/postgres"
	"github.com/thiagogenez/labflow/services/order-api/migrations"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }

func TestServeChecksTheGiveUpTime(t *testing.T) {
	const refusal = "PAYMENT_GIVE_UP_AFTER must be at least 1m"
	t.Run("REC-24 refuses to start with a give-up time shorter than 1 minute", func(t *testing.T) {
		t.Setenv("PAYMENT_GIVE_UP_AFTER", "59s")
		if err := serve(t.Context()); err == nil || !strings.Contains(err.Error(), refusal) {
			t.Fatalf("serve returned %v, want a refusal saying %q", err, refusal)
		}
	})
	// The rest of the configuration is missing here, so serve still refuses
	// to start, but not for the give-up time.
	for name, value := range map[string]string{"1 minute": "1m", "the default of 15 minutes": ""} {
		t.Run("REC-24 accepts "+name, func(t *testing.T) {
			if value != "" {
				t.Setenv("PAYMENT_GIVE_UP_AFTER", value)
			}
			if err := serve(t.Context()); err == nil || strings.Contains(err.Error(), refusal) {
				t.Fatalf("serve returned %v, want an error about other settings only", err)
			}
		})
	}
}

// When the HTTP server cannot start, serve returns its error: the
// reconciler, which serve waits for, must not keep the process alive with no
// health endpoint and no exit code.
func TestServeReturnsWhenTheServerCannotStart(t *testing.T) {
	dsn := pgtest.NewDSN(t)
	if err := postgres.Migrate(t.Context(), dsn, slog.New(slog.DiscardHandler), migrations.All...); err != nil {
		t.Fatal(err)
	}
	db, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	password, _ := db.User.Password()
	db.User = url.User(db.User.Username())
	dir := t.TempDir()
	for name, value := range map[string]string{
		"db": password, "rabbitmq": "unused", "token-key": base64.StdEncoding.EncodeToString(make([]byte, 32)),
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = taken.Close() })
	for name, value := range map[string]string{
		"HTTP_ADDR":              taken.Addr().String(),
		"SHUTDOWN_DELAY":         "1ms",
		"LOG_LEVEL":              "error",
		"OTEL_TRACES_EXPORTER":   "none",
		"DATABASE_URL":           db.String(),
		"DATABASE_PASSWORD_FILE": filepath.Join(dir, "db"),
		"PAYMENT_API_URL":        "http://127.0.0.1:1",
		"SHIPPING_API_URL":       "http://127.0.0.1:1",
		"FLAT_RATES_FILE":        "flat-rates.json",
		"ORDER_TOKEN_KEY_FILE":   filepath.Join(dir, "token-key"),
		"BROKER":                 "rabbitmq",
		"RABBITMQ_URL":           "amqp://order-api@127.0.0.1:1/labflow",
		"RABBITMQ_PASSWORD_FILE": filepath.Join(dir, "rabbitmq"),
	} {
		t.Setenv(name, value)
	}
	returned := make(chan error, 1)
	go func() { returned <- serve(t.Context()) }()
	select {
	case err := <-returned:
		if err == nil || !strings.Contains(err.Error(), "address already in use") {
			t.Fatalf("serve returned %v, want the listener's error", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not return after the HTTP server failed to start")
	}
}
