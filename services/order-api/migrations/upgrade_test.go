package migrations_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"reflect"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/thiagogenez/labflow/libs/go/idempotency"
	"github.com/thiagogenez/labflow/libs/go/outbox"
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

// A database from before libs/go/outbox, holding an event not yet published,
// takes the library's migration, and the relay then publishes that event
// intact with order-api's broker permissions.
func TestUpgradeKeepsPendingEvents(t *testing.T) {
	ctx := t.Context()
	log := slog.New(slog.DiscardHandler)
	dsn := pgtest.NewDSN(t)
	if err := postgres.Migrate(ctx, dsn, log, idempotency.Migration, migrations.Migration); err != nil {
		t.Fatal(err)
	}
	pool, err := postgres.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	id := uuid.Must(uuid.NewV7()).String()
	payload := fmt.Sprintf(`{"id": %q, "type": %q, "subject": "o1"}`, id, order.TypeOrderPlaced)
	if _, err := pool.Exec(ctx, `INSERT INTO outbox (id, aggregatetype, aggregateid, type, payload)
		VALUES ($1, 'orders', 'o1', $2, $3)`, id, order.TypeOrderPlaced, payload); err != nil {
		t.Fatal(err)
	}

	if err := postgres.Migrate(ctx, dsn, log, migrations.All...); err != nil {
		t.Fatal(err)
	}
	rabbitmqtest.Purge(t, "email-worker")
	relay := outbox.NewRelay(pool, rabbitmq.NewPublisher(rabbitmqtest.URL(t, "order-api"), "test"), log)
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		relay.Run(runCtx)
		close(done)
	}()
	defer func() { stop(); <-done }()

	d := rabbitmqtest.Get(t, "email-worker")
	var got, want any
	if err := json.Unmarshal(d.Body, &got); err != nil {
		t.Fatal(err)
	}
	_ = json.Unmarshal([]byte(payload), &want)
	if d.MessageId != id || !reflect.DeepEqual(got, want) {
		t.Errorf("published %s %s, want %s %s", d.MessageId, d.Body, id, payload)
	}
}

// The upgrade does not block checkout: with a write open on the outbox, the
// library's migrations wait for it, while further writes go through. A
// plain CREATE INDEX, even IF NOT EXISTS, would queue its lock behind the
// open write and make every later write wait.
func TestUpgradeDoesNotBlockWrites(t *testing.T) {
	ctx := t.Context()
	log := slog.New(slog.DiscardHandler)
	dsn := pgtest.NewDSN(t)
	if err := postgres.Migrate(ctx, dsn, log, idempotency.Migration, migrations.Migration); err != nil {
		t.Fatal(err)
	}
	pool, err := postgres.Connect(ctx, dsn) // the application's 2-second lock timeout
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	insert := func(q interface {
		Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	}) error {
		_, err := q.Exec(ctx, `INSERT INTO outbox (id, aggregatetype, aggregateid, type, payload)
			VALUES ($1, 'orders', 'o1', $2, '{}')`, uuid.Must(uuid.NewV7()).String(), order.TypeOrderPlaced)
		return err
	}
	open, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = open.Rollback(context.Background()) }()
	if err := insert(open); err != nil {
		t.Fatal(err)
	}
	migrated := make(chan error, 1)
	go func() { migrated <- postgres.Migrate(context.Background(), dsn, log, migrations.All...) }()
	// Wait until the migration waits on a lock behind the open write.
	for waiting := 0; waiting == 0; {
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND query ILIKE '%INDEX%outbox%'`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-migrated:
			t.Fatalf("the migration ended without waiting for the open write: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
	}
	if err := insert(pool); err != nil {
		t.Errorf("a write during the upgrade failed: %v", err)
	}
	if err := open.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-migrated; err != nil {
		t.Fatal(err)
	}
	var valid int
	err = pool.QueryRow(ctx, `SELECT count(*) FROM pg_index
		WHERE indexrelid IN ('outbox_unpublished'::regclass, 'outbox_published'::regclass) AND indisvalid`).Scan(&valid)
	if err != nil || valid != 2 {
		t.Errorf("valid outbox indexes = %d, %v; want 2", valid, err)
	}
}

// An index build interrupted by a failure leaves an invalid index; goose runs
// the migration again, which must replace it.
func TestIndexMigrationReplacesAnInvalidIndex(t *testing.T) {
	ctx := t.Context()
	log := slog.New(slog.DiscardHandler)
	dsn := pgtest.NewDSN(t)
	if err := postgres.Migrate(ctx, dsn, log, migrations.All...); err != nil {
		t.Fatal(err)
	}
	pool, err := postgres.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	// As an interrupted CREATE INDEX CONCURRENTLY leaves them, with the
	// migration not recorded.
	for _, q := range []string{
		`UPDATE pg_index SET indisvalid = false WHERE indexrelid IN ('outbox_unpublished'::regclass, 'outbox_published'::regclass)`,
		`DELETE FROM goose.outbox_version WHERE version_id = 2`,
	} {
		if _, err := pool.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if err := postgres.Migrate(ctx, dsn, log, migrations.All...); err != nil {
		t.Fatal(err)
	}
	var valid int
	err = pool.QueryRow(ctx, `SELECT count(*) FROM pg_index
		WHERE indexrelid IN ('outbox_unpublished'::regclass, 'outbox_published'::regclass) AND indisvalid`).Scan(&valid)
	if err != nil || valid != 2 {
		t.Errorf("valid outbox indexes = %d, %v; want 2", valid, err)
	}
}

const (
	createOrders    = "00001_create_orders.sql"
	reconcileOrders = "00002_reconcile_pending_orders.sql"
	indexOrders     = "00003_index_orders_due_for_reconciliation.sql"
)

// upTo is the service's schema with only the named migration files, under
// the same version table: the schema of an earlier release.
func upTo(t *testing.T, names ...string) postgres.Migration {
	t.Helper()
	files := fstest.MapFS{}
	for _, name := range names {
		sql, err := fs.ReadFile(migrations.Migration.FS, name)
		if err != nil {
			t.Fatal(err)
		}
		files[name] = &fstest.MapFile{Data: sql}
	}
	return postgres.Migration{FS: files, Name: migrations.Migration.Name}
}

// insertPendingOrder stores a pending order as the release before the
// reconciler did: it names none of the reconciler's columns.
func insertPendingOrder(ctx context.Context, q interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}) (string, error) {
	id := uuid.Must(uuid.NewV7()).String()
	_, err := q.Exec(ctx, `INSERT INTO orders (id, idempotency_key, request_hash, status, email, first_name, last_name,
			address_line1, address_line2, postal_code, city, country,
			shipping_zone, shipping_speed, shipping_rate_source, shipping_net, shipping_tax, shipping_gross,
			net_total, tax_total, gross_total, payment_token)
		VALUES ($1::uuid, $1::text, '\x00', 'pending_payment', 'ada@example.com', 'Ada', 'Lovelace', 'Musterstraße 1', '', '10115', 'Berlin', 'DE',
			'DE', 'standard', 'flat_rate', 496, 94, 590, 496, 94, 590, 'tok_test')`, id)
	return id, err
}

// A pending order is only reconciled when it has a due time. Orders stranded
// before the upgrade get one, and so does an order the earlier release
// inserts after it, during a rollout or after a rollback.
func TestUpgradeGivesEveryPendingOrderADueTime(t *testing.T) {
	ctx := t.Context()
	log := slog.New(slog.DiscardHandler)
	dsn := pgtest.NewDSN(t)
	if err := postgres.Migrate(ctx, dsn, log, idempotency.Migration, upTo(t, createOrders)); err != nil {
		t.Fatal(err)
	}
	pool, err := postgres.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	stranded, err := insertPendingOrder(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := postgres.Migrate(ctx, dsn, log, migrations.All...); err != nil {
		t.Fatal(err)
	}
	later, err := insertPendingOrder(ctx, pool)
	if err != nil {
		t.Fatalf("the earlier release's insert fails on the new schema: %v", err)
	}
	for name, id := range map[string]string{"stranded before the upgrade": stranded, "inserted by the earlier release after it": later} {
		var due bool
		var reconciliations int
		if err := pool.QueryRow(ctx, `SELECT reconcile_at BETWEEN now() - interval '1 minute' AND now() + interval '15 seconds', reconciliations
			FROM orders WHERE id = $1`, id).Scan(&due, &reconciliations); err != nil {
			t.Fatal(err)
		}
		if !due || reconciliations != 0 {
			t.Errorf("order %s: due within 15 seconds %t, %d reconciliations; want true and 0", name, due, reconciliations)
		}
	}
}

// orderIndex returns whether the index of the orders due is valid, and its
// definition.
func orderIndex(ctx context.Context, t *testing.T, pool *pgxpool.Pool) (valid bool, definition string) {
	t.Helper()
	if err := pool.QueryRow(ctx, `SELECT indisvalid, pg_get_indexdef(indexrelid) FROM pg_index
		WHERE indexrelid = 'orders_reconcile_due'::regclass`).Scan(&valid, &definition); err != nil {
		t.Fatal(err)
	}
	return valid, definition
}

const dueIndex = "(reconcile_at) WHERE (status = 'pending_payment'::text)"

// The index of the orders due is built without blocking checkout: with a
// write open on orders, the build itself waits for it while further orders
// are stored. A plain CREATE INDEX would queue its lock behind the open
// write and make every later write wait.
func TestReconcileIndexIsBuiltBesideWrites(t *testing.T) {
	ctx := t.Context()
	log := slog.New(slog.DiscardHandler)
	dsn := pgtest.NewDSN(t)
	if err := postgres.Migrate(ctx, dsn, log, idempotency.Migration, upTo(t, createOrders, reconcileOrders)); err != nil {
		t.Fatal(err)
	}
	pool, err := postgres.Connect(ctx, dsn) // the application's 2-second lock timeout
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	open, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = open.Rollback(context.Background()) }()
	if _, err := insertPendingOrder(ctx, open); err != nil {
		t.Fatal(err)
	}
	migrated := make(chan error, 1)
	go func() { migrated <- postgres.Migrate(context.Background(), dsn, log, migrations.All...) }()
	// Wait until the build, not the drop before it, waits behind the open write.
	for waiting := 0; waiting == 0; {
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND query ILIKE '%CREATE INDEX%orders_reconcile_due%' AND query NOT ILIKE '%pg_stat_activity%'`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-migrated:
			t.Fatalf("the migration ended without waiting for the open write: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
	}
	if _, err := insertPendingOrder(ctx, pool); err != nil {
		t.Errorf("an order stored during the build failed: %v", err)
	}
	if err := open.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-migrated; err != nil {
		t.Fatal(err)
	}
	if ok, definition := orderIndex(ctx, t, pool); !ok || !strings.Contains(definition, dueIndex) {
		t.Errorf("index valid %t, %s; want a valid index of the orders due", ok, definition)
	}
}

// An interrupted build leaves the index invalid, with the migration
// unrecorded; run again, the migration replaces it.
func TestReconcileIndexIsRebuiltWhenLeftInvalid(t *testing.T) {
	ctx := t.Context()
	log := slog.New(slog.DiscardHandler)
	dsn := pgtest.NewDSN(t)
	if err := postgres.Migrate(ctx, dsn, log, idempotency.Migration, upTo(t, createOrders, reconcileOrders)); err != nil {
		t.Fatal(err)
	}
	pool, err := postgres.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	// A concurrent build that fails leaves its index invalid, as one that is
	// interrupted does: here a unique index over two equal rows.
	for range 2 {
		if _, err := insertPendingOrder(ctx, pool); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `CREATE UNIQUE INDEX CONCURRENTLY orders_reconcile_due ON orders (status)`); err == nil {
		t.Fatal("the unique index was built over equal rows")
	}
	if ok, _ := orderIndex(ctx, t, pool); ok {
		t.Fatal("the failed build left a valid index: the test needs an invalid one")
	}
	if err := postgres.Migrate(ctx, dsn, log, migrations.All...); err != nil {
		t.Fatal(err)
	}
	if ok, definition := orderIndex(ctx, t, pool); !ok || !strings.Contains(definition, dueIndex) {
		t.Errorf("index valid %t, %s; want a valid index of the orders due", ok, definition)
	}
}

// The columns that hold a late charge's refund arrive empty: orders stored
// before the upgrade have no refund, and neither has an order the earlier
// release, which names none of the two, stores after it.
func TestUpgradeAddsTheRefundColumnsEmpty(t *testing.T) {
	t.Run("LCO-09 the refund's columns apply on the previous schema with orders in it, and every order is without a refund", func(t *testing.T) {
		ctx := t.Context()
		log := slog.New(slog.DiscardHandler)
		dsn := pgtest.NewDSN(t)
		if err := postgres.Migrate(ctx, dsn, log, idempotency.Migration, upTo(t, createOrders, reconcileOrders, indexOrders)); err != nil {
			t.Fatal(err)
		}
		pool, err := postgres.Connect(ctx, dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		if _, err := insertPendingOrder(ctx, pool); err != nil {
			t.Fatal(err)
		}
		if err := postgres.Migrate(ctx, dsn, log, migrations.All...); err != nil {
			t.Fatal(err)
		}
		if _, err := insertPendingOrder(ctx, pool); err != nil {
			t.Fatalf("the earlier release's insert fails on the new schema: %v", err)
		}
		var orders, without int
		if err := pool.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE late_charge_refund_amount IS NULL AND late_charge_refunded_at IS NULL)
			FROM orders`).Scan(&orders, &without); err != nil {
			t.Fatal(err)
		}
		if orders != 2 || without != 2 {
			t.Errorf("%d of %d orders are without a refund, want 2 of 2", without, orders)
		}
	})
}
