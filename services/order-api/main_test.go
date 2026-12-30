package main

import (
	"context"
	"encoding/base64"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/thiagogenez/labflow/libs/go/config"
	"github.com/thiagogenez/labflow/libs/go/httpserver"
	"github.com/thiagogenez/labflow/libs/go/pgtest"
	"github.com/thiagogenez/labflow/libs/go/postgres"
	"github.com/thiagogenez/labflow/libs/go/rabbitmq"
	"github.com/thiagogenez/labflow/libs/go/rabbitmqtest"
	"github.com/thiagogenez/labflow/services/order-api/internal/order"
	"github.com/thiagogenez/labflow/services/order-api/migrations"
)

func TestMain(m *testing.M) {
	os.Exit(rabbitmqtest.Main(func() int { return pgtest.Main(m) }))
}

func TestGiveUpTime(t *testing.T) {
	const name, refusal = "PAYMENT_GIVE_UP_AFTER", "PAYMENT_GIVE_UP_AFTER must be at least 1m"
	for _, tt := range []struct {
		test    string
		value   string // "" leaves the variable unset
		want    time.Duration
		refused bool
	}{
		{"REC-24 without the setting the give-up time is 15 minutes", "", 15 * time.Minute, false},
		{"REC-24 the setting is the give-up time", "2m", 2 * time.Minute, false},
		{"REC-24 1 minute is accepted", "1m", time.Minute, false},
		{"REC-24 less than 1 minute is refused", "59s", 0, true},
	} {
		t.Run(tt.test, func(t *testing.T) {
			t.Setenv(name, tt.value) // restored after the test
			if tt.value == "" {
				if err := os.Unsetenv(name); err != nil {
					t.Fatal(err)
				}
			}
			env := config.FromEnviron()
			got, err := giveUpTime(env), env.Err()
			switch {
			case tt.refused && (err == nil || !strings.Contains(err.Error(), refusal)):
				t.Fatalf("the configuration error is %v, want one saying %q", err, refusal)
			case !tt.refused && (err != nil || got != tt.want):
				t.Fatalf("give-up time %v, error %v; want %v and none", got, err, tt.want)
			}
		})
	}
	t.Run("REC-24 order-api refuses to start with a give-up time shorter than 1 minute", func(t *testing.T) {
		t.Setenv(name, "59s")
		if err := serve(t.Context()); err == nil || !strings.Contains(err.Error(), refusal) {
			t.Fatalf("serve returned %v, want a refusal saying %q", err, refusal)
		}
	})
}

// When the HTTP server cannot start, serve returns its error: the
// reconciler, which serve waits for, must not keep the process alive with no
// health endpoint and no exit code.
func TestServeReturnsWhenTheServerCannotStart(t *testing.T) {
	dsn := pgtest.NewDSN(t)
	if err := postgres.Migrate(t.Context(), dsn, slog.New(slog.DiscardHandler), migrations.All...); err != nil {
		t.Fatal(err)
	}
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = taken.Close() })
	configure(t, dsn, taken.Addr().String(), "amqp://order-api:unused@127.0.0.1:1/labflow")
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

// configure sets serve's environment for a database, an HTTP address and a
// broker, each given as a URL with its password, which goes to a secret file
// as the service requires.
func configure(t *testing.T, dsn, httpAddr, broker string) {
	t.Helper()
	dir := t.TempDir()
	secret := func(name, raw string) (withoutPassword, file string) {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		password, _ := u.User.Password()
		u.User = url.User(u.User.Username())
		file = filepath.Join(dir, name)
		if err := os.WriteFile(file, []byte(password), 0o600); err != nil {
			t.Fatal(err)
		}
		return u.String(), file
	}
	db, dbPassword := secret("db", dsn)
	rabbit, rabbitPassword := secret("rabbitmq", broker)
	tokenKey := filepath.Join(dir, "token-key")
	if err := os.WriteFile(tokenKey, []byte(base64.StdEncoding.EncodeToString(make([]byte, 32))), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]string{
		"HTTP_ADDR":              httpAddr,
		"SHUTDOWN_DELAY":         "1ms",
		"LOG_LEVEL":              "error",
		"OTEL_TRACES_EXPORTER":   "none",
		"DATABASE_URL":           db,
		"DATABASE_PASSWORD_FILE": dbPassword,
		"PAYMENT_API_URL":        "http://127.0.0.1:1",
		"SHIPPING_API_URL":       "http://127.0.0.1:1",
		"FLAT_RATES_FILE":        "flat-rates.json",
		"ORDER_TOKEN_KEY_FILE":   tokenKey,
		"BROKER":                 "rabbitmq",
		"RABBITMQ_URL":           rabbit,
		"RABBITMQ_PASSWORD_FILE": rabbitPassword,
	} {
		t.Setenv(name, value)
	}
}

// The running service consumes its queue: an event payment-api publishes for
// an order that failed for lack of confirmation ends as a refund recorded on
// that order.
func TestServeRecordsALateChargeRefundFromItsQueue(t *testing.T) {
	t.Run("LCO-02 an event payment-api publishes is recorded on its order by the running service", func(t *testing.T) {
		dsn := pgtest.NewDSN(t)
		if err := postgres.Migrate(t.Context(), dsn, slog.New(slog.DiscardHandler), migrations.All...); err != nil {
			t.Fatal(err)
		}
		pool, err := postgres.Connect(t.Context(), dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		orderID := uuid.Must(uuid.NewV7()).String()
		if _, err := pool.Exec(t.Context(), `INSERT INTO orders (id, idempotency_key, request_hash, status, email, first_name, last_name,
				address_line1, address_line2, postal_code, city, country,
				shipping_zone, shipping_speed, shipping_rate_source, shipping_net, shipping_tax, shipping_gross,
				net_total, tax_total, gross_total, payment_token)
			VALUES ($1::uuid, $1::text, '\x00', 'payment_failed', 'ada@example.com', 'Ada', 'Lovelace', 'Musterstraße 1', '', '10115', 'Berlin', 'DE',
				'DE', 'standard', 'flat_rate', 496, 94, 590, 496, 94, 590, 'tok_test')`, orderID); err != nil {
			t.Fatal(err)
		}
		rabbitmqtest.Purge(t, service)
		configure(t, dsn, "127.0.0.1:0", rabbitmqtest.URL(t, service))
		ctx, stop := context.WithCancel(t.Context())
		returned := make(chan error, 1)
		go func() { returned <- serve(ctx) }()
		t.Cleanup(func() {
			stop()
			select {
			case err := <-returned:
				if err != nil {
					t.Errorf("serve returned %v", err)
				}
			case <-time.After(30 * time.Second):
				t.Error("serve did not return after its context ended")
			}
		})

		eventID := uuid.Must(uuid.NewV7()).String()
		body := fmt.Sprintf(`{"specversion":"1.0","id":%q,"source":"/payment-api","type":%q,"subject":%q,"time":%q,
			"datacontenttype":"application/json","traceparent":"00-4bf92f3577b34da6a3ce929d0e0e4736-7a085853722dc6d2-01",
			"data":{"order_id":%q,"amount":590,"currency":"EUR"}}`,
			eventID, order.TypePaymentLateChargeRefunded, orderID, time.Now().UTC().Format(time.RFC3339), orderID)
		publisher := rabbitmq.NewPublisher(rabbitmqtest.URL(t, "payment-api"), "test")
		t.Cleanup(publisher.Close)
		if err := publisher.Publish(t.Context(), []rabbitmq.Message{{ID: eventID, RoutingKey: order.TypePaymentLateChargeRefunded, Body: []byte(body)}})[0]; err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(15 * time.Second)
		for {
			var amount *int64
			if err := pool.QueryRow(t.Context(), `SELECT late_charge_refund_amount FROM orders WHERE id = $1`, orderID).Scan(&amount); err != nil {
				t.Fatal(err)
			}
			if amount != nil && *amount == 590 {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("the order holds the refund amount %v after 15 seconds, want 590", amount)
			}
			time.Sleep(100 * time.Millisecond)
		}
	})
}

// The consumer never gates the service: with no broker to reach, the
// consumer keeps trying to connect and the service still answers ready, so
// checkout goes on.
func TestServeIsReadyWithoutABroker(t *testing.T) {
	t.Run("LCO-20 with the broker unreachable the service is ready and its consumer keeps trying", func(t *testing.T) {
		dsn := pgtest.NewDSN(t)
		if err := postgres.Migrate(t.Context(), dsn, slog.New(slog.DiscardHandler), migrations.All...); err != nil {
			t.Fatal(err)
		}
		free, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := free.Addr().String()
		_ = free.Close() // the service takes the port just freed
		configure(t, dsn, addr, "amqp://order-api:unused@127.0.0.1:1/labflow")
		ctx, stop := context.WithCancel(t.Context())
		returned := make(chan error, 1)
		go func() { returned <- serve(ctx) }()
		deadline := time.Now().Add(10 * time.Second)
		for httpserver.Probe(ctx, addr) != nil {
			if time.Now().After(deadline) {
				t.Fatalf("the service is not ready after 10 seconds: %v", httpserver.Probe(ctx, addr))
			}
			time.Sleep(100 * time.Millisecond)
		}
		// Longer than the consumer's first wait: it is still trying, and the
		// service is still ready.
		time.Sleep(1500 * time.Millisecond)
		if err := httpserver.Probe(ctx, addr); err != nil {
			t.Errorf("the service stopped being ready: %v", err)
		}
		stop()
		select {
		case err := <-returned:
			if err != nil {
				t.Errorf("serve returned %v", err)
			}
		case <-time.After(30 * time.Second):
			t.Error("serve did not return: its consumer did not stop trying")
		}
	})
}
