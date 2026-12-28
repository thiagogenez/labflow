// Command payment-api charges orders through the card payment provider and
// keeps each order's payment state. It cancels a charge on request, refunds
// one the provider reports as succeeded after its cancellation, and
// publishes that refund's event from a transactional outbox to the broker.
//
// Its confirm-refund and watch-charge commands are for a person, after a
// late charge's refund came to need attention or the watch on a cancelled
// charge was abandoned: see confirmRefund and watchCharge.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/thiagogenez/labflow/libs/go/config"
	"github.com/thiagogenez/labflow/libs/go/httpserver"
	"github.com/thiagogenez/labflow/libs/go/idempotency"
	"github.com/thiagogenez/labflow/libs/go/logging"
	"github.com/thiagogenez/labflow/libs/go/outbox"
	"github.com/thiagogenez/labflow/libs/go/postgres"
	"github.com/thiagogenez/labflow/libs/go/rabbitmq"
	"github.com/thiagogenez/labflow/libs/go/telemetry"
	"github.com/thiagogenez/labflow/services/payment-api/internal/payment"
	"github.com/thiagogenez/labflow/services/payment-api/migrations"
)

const service = "payment-api"

// version is reported as service.version; the image pipeline will set it
// with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout); err != nil {
		logging.New(os.Stderr, service, slog.LevelInfo).Error("exiting", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout io.Writer) error {
	cmd := "serve"
	if len(args) > 0 {
		cmd, args = args[0], args[1:]
	}
	switch cmd {
	case "serve":
		return serve(ctx)
	case "migrate":
		return postgres.MigrateFromEnv(ctx, service, migrations.All...)
	case "healthcheck":
		return httpserver.Probe(ctx, config.FromEnviron().String("HTTP_ADDR", ":8080"))
	case "confirm-refund":
		return confirmRefund(ctx, args, stdout)
	case "watch-charge":
		return watchCharge(ctx, args, stdout)
	}
	return fmt.Errorf("unknown command %q: use serve, migrate, healthcheck, confirm-refund or watch-charge", cmd)
}

// confirmRefund is the way out for a late charge's refund that needs
// attention: a person runs it with the order ID after refunding the customer
// by other means, or after seeing at the provider that the refund did
// happen. It marks the refund confirmed and writes its event, as when the
// provider confirms one. Run again, it does nothing and says so.
func confirmRefund(ctx context.Context, args []string, stdout io.Writer) error {
	return byHand(ctx, "confirm-refund", args, stdout, (*payment.Service).ConfirmRefundByHand)
}

// watchCharge is the way out for an abandoned watch: a person runs it with
// the order ID after seeing at the provider that a cancelled payment's
// charge was, or may have been, charged after all. The resolver then reads
// the charge again and refunds it if it is paid.
func watchCharge(ctx context.Context, args []string, stdout io.Writer) error {
	return byHand(ctx, "watch-charge", args, stdout, (*payment.Service).WatchChargeByHand)
}

// byHand runs one of a person's commands on an order's payment, with the
// application's database role (DATABASE_URL), and prints the one line that
// says what it did.
func byHand(ctx context.Context, name string, args []string, stdout io.Writer,
	do func(*payment.Service, context.Context, string) (string, error)) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: payment-api %s <order ID>", name)
	}
	env := config.FromEnviron()
	dsn := postgres.DSNFromEnv(env, "DATABASE_URL")
	if err := env.Err(); err != nil {
		return fmt.Errorf("invalid configuration: %w", err)
	}
	// Logs go to stderr: stdout holds the one line.
	log := logging.New(os.Stderr, service, slog.LevelInfo)
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	// An event the command writes carries the trace context of its span.
	flushTraces, err := telemetry.Setup(ctx, service, version, log)
	if err != nil {
		return err
	}
	defer flushTraces()
	pool, err := postgres.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer pool.Close()
	done, err := do(payment.NewService(payment.NewStore(pool), nil, log), ctx, args[0])
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(stdout, done)
	return err
}

func serve(ctx context.Context) error {
	env := config.FromEnviron()
	level, levelErr := logging.ParseLevel(env.String("LOG_LEVEL", "info"))
	httpCfg := httpserver.ConfigFromEnv(env)
	dsn := postgres.DSNFromEnv(env, "DATABASE_URL")
	pspURL := env.URL("PSP_BASE_URL")
	pspKey := env.Secret("PSP_SECRET_KEY")
	pspTimeout := env.Duration("PSP_TIMEOUT", 3*time.Second)
	resolveInterval := env.Duration("RESOLVE_INTERVAL", 10*time.Second)
	brokerURL := rabbitmq.URLFromEnv(env)
	// Shutdown waits for the resolver's round in progress, which ends within
	// one interval.
	env.Check(resolveInterval <= httpCfg.ShutdownDelay+httpCfg.ShutdownTimeout,
		"RESOLVE_INTERVAL must be at most SHUTDOWN_DELAY plus SHUTDOWN_TIMEOUT, so the round in progress ends within the shutdown")
	// A round cuts its provider calls short when it ends, and a refund request
	// cut short does not count as unanswered. A round no longer than the
	// provider timeout would cut every request to a provider that stalls: none
	// would count, and the refund would never be handed to a person. Twice
	// the timeout leaves a round's first request room to time out.
	env.Check(resolveInterval >= 2*pspTimeout,
		"RESOLVE_INTERVAL must be at least twice PSP_TIMEOUT, so a provider call that times out ends, and counts as unanswered, before its round does")
	if err := errors.Join(levelErr, env.Err()); err != nil {
		return fmt.Errorf("invalid configuration: %w", err)
	}
	log := logging.New(os.Stdout, service, level)

	flushTraces, err := telemetry.Setup(ctx, service, version, log)
	if err != nil {
		return err
	}
	defer flushTraces()

	pool, err := postgres.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer pool.Close()

	idem := idempotency.NewStore(pool, log)
	go idem.RunJanitor(ctx, 10*time.Minute)
	svc := payment.NewService(payment.NewStore(pool), payment.NewProvider(pspURL, pspKey, pspTimeout), log)
	// The relay runs beside payments but never gates them: with the broker
	// down, charges, cancellations and refunds go on, their events wait in
	// the outbox, and /readyz checks only PostgreSQL.
	relay := outbox.NewRelay(pool, rabbitmq.NewPublisher(brokerURL, service+" outbox relay"), log)
	background, stopBackground := context.WithCancel(ctx)
	var running sync.WaitGroup
	running.Go(func() { svc.RunResolver(background, resolveInterval) })
	running.Go(func() { relay.Run(background) })
	// Also when the server fails to start; the resolver's round and the
	// relay's batch in progress finish before the pool closes.
	defer running.Wait()
	defer stopBackground()

	mux := http.NewServeMux()
	payment.Register(mux, svc, idem, log)
	return httpserver.New(httpCfg, log, mux, pool.Ping).Run(ctx)
}
