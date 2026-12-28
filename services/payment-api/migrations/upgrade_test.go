package migrations_test

import (
	"errors"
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

	"github.com/thiagogenez/labflow/libs/go/idempotency"
	"github.com/thiagogenez/labflow/libs/go/pgtest"
	"github.com/thiagogenez/labflow/libs/go/postgres"
	"github.com/thiagogenez/labflow/services/payment-api/internal/payment"
	"github.com/thiagogenez/labflow/services/payment-api/migrations"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }

// previous is the service's schema before a payment could be cancelled: its
// first migration alone, under the same version table.
func previous(t *testing.T) postgres.Migration {
	t.Helper()
	const first = "00001_create_payments.sql"
	sql, err := fs.ReadFile(migrations.Migration.FS, first)
	if err != nil {
		t.Fatal(err)
	}
	return postgres.Migration{FS: fstest.MapFS{first: {Data: sql}}, Name: migrations.Migration.Name}
}

func newID() string { return uuid.Must(uuid.NewV7()).String() }

// A database at the previous schema, holding pending, succeeded and failed
// payments, takes the migrations that add cancellations: the payments keep
// their meaning, the new constraints are validated and enforced, and a
// cancelled payment can then be stored.
func TestUpgradeKeepsPaymentsAndStoresCancelledOnes(t *testing.T) {
	ctx := t.Context()
	log := slog.New(slog.DiscardHandler)
	dsn := pgtest.NewDSN(t)
	if err := postgres.Migrate(ctx, dsn, log, idempotency.Migration, previous(t)); err != nil {
		t.Fatal(err)
	}
	pool, err := postgres.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	const insert = `INSERT INTO payments (order_id, token, amount, currency, status, psp_charge_id, decline_code, attempts)
		VALUES ($1, $2, $3, $4, $5, NULLIF($6, ''), NULLIF($7, ''), $8)`
	before := []payment.Payment{
		{OrderID: newID(), Token: "tok_unanswered", Amount: 13240, Currency: "EUR", Status: payment.StatusPending},
		{OrderID: newID(), Token: "tok_pending", Amount: 1, Currency: "EUR", Status: payment.StatusPending, ChargeID: "ch_pending", Attempts: 2},
		{OrderID: newID(), Token: "tok_paid", Amount: 1<<53 - 1, Currency: "EUR", Status: payment.StatusSucceeded, ChargeID: "ch_paid", Attempts: 1},
		{OrderID: newID(), Token: "tok_declined", Amount: 590, Currency: "EUR", Status: payment.StatusFailed, ChargeID: "ch_declined", DeclineCode: "insufficient_funds", Attempts: 1},
	}
	for _, p := range before {
		if _, err := pool.Exec(ctx, insert, p.OrderID, p.Token, p.Amount, p.Currency, p.Status, p.ChargeID, p.DeclineCode, p.Attempts); err != nil {
			t.Fatal(err)
		}
	}
	// The previous schema is the one under test: it has no cancelled payments.
	if _, err := pool.Exec(ctx, insert, newID(), "tok", 1, "EUR", payment.StatusCancelled, "", "", 0); err == nil {
		t.Fatal("the previous schema already stores a cancelled payment")
	}

	if err := postgres.Migrate(ctx, dsn, log, migrations.All...); err != nil {
		t.Fatal(err)
	}

	store := payment.NewStore(pool)
	for _, want := range before {
		if got, err := store.Get(ctx, want.OrderID); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("after the upgrade: %+v, %v; want %+v", got, err, want)
		}
	}
	counts := []struct {
		name, query string
		want        int
	}{
		{"payments without any cancellation data", `SELECT count(*) FROM payments
			WHERE cancelled_at IS NULL AND cancel_traceparent IS NULL AND late_check_at IS NULL AND late_checks = 0`, len(before)},
		{"validated constraints", `SELECT count(*) FROM pg_constraint WHERE conrelid = 'payments'::regclass
			AND conname IN ('payments_status_check', 'payments_details_check') AND convalidated`, 2},
		{"valid late-check indexes", `SELECT count(*) FROM pg_index WHERE indexrelid = 'payments_late_check'::regclass AND indisvalid`, 1},
	}
	for _, c := range counts {
		var got int
		if err := pool.QueryRow(ctx, c.query).Scan(&got); err != nil || got != c.want {
			t.Errorf("%s: %d, %v; want %d", c.name, got, err, c.want)
		}
	}
	refused := map[string]string{
		"an unknown status":                     `INSERT INTO payments (order_id, token, amount, currency, status) VALUES ($1, 'tok', 1, 'EUR', 'refunded')`,
		"a pending payment without its details": `INSERT INTO payments (order_id, status) VALUES ($1, 'pending')`,
		"a succeeded payment without a token":   `INSERT INTO payments (order_id, amount, currency, status) VALUES ($1, 1, 'EUR', 'succeeded')`,
	}
	for name, query := range refused {
		_, err := pool.Exec(ctx, query, newID())
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23514" { // check_violation
			t.Errorf("%s: %v, want a check violation", name, err)
		}
	}

	now := time.Now().Truncate(time.Microsecond) // PostgreSQL keeps microseconds
	id := newID()
	got, created, err := store.CreateCancelled(ctx, id, now)
	if want := (payment.Payment{OrderID: id, Status: payment.StatusCancelled}); err != nil || !created || !reflect.DeepEqual(got, want) {
		t.Fatalf("cancelled payment: %+v, created %v, %v; want %+v", got, created, err, want)
	}
	var recorded int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM payments WHERE order_id = $1 AND cancelled_at = $2`, id, now).Scan(&recorded); err != nil || recorded != 1 {
		t.Errorf("%d cancelled payments recorded at %v, %v; want 1", recorded, now, err)
	}
}

// The index migration can be interrupted: its concurrent build then leaves an
// invalid index behind, with the migration unrecorded. Run again, it replaces
// that index with a valid one.
func TestUpgradeRebuildsAnIndexLeftInvalid(t *testing.T) {
	ctx := t.Context()
	log := slog.New(slog.DiscardHandler)
	dsn := pgtest.NewDSN(t)
	const first, second = "00001_create_payments.sql", "00002_cancel_payments_and_refund_late_charges.sql"
	interrupted := fstest.MapFS{}
	for _, name := range []string{first, second} {
		sql, err := fs.ReadFile(migrations.Migration.FS, name)
		if err != nil {
			t.Fatal(err)
		}
		interrupted[name] = &fstest.MapFile{Data: sql}
	}
	if err := postgres.Migrate(ctx, dsn, log, idempotency.Migration, postgres.Migration{FS: interrupted, Name: migrations.Migration.Name}); err != nil {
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
		if _, err := pool.Exec(ctx, `INSERT INTO payments (order_id, status) VALUES ($1, 'cancelled')`, newID()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `CREATE UNIQUE INDEX CONCURRENTLY payments_late_check ON payments (status)`); err == nil {
		t.Fatal("the unique index was built over equal rows")
	}
	valid := func() (ok bool, definition string) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT indisvalid, pg_get_indexdef(indexrelid) FROM pg_index
			WHERE indexrelid = 'payments_late_check'::regclass`).Scan(&ok, &definition); err != nil {
			t.Fatal(err)
		}
		return ok, definition
	}
	if ok, _ := valid(); ok {
		t.Fatal("the failed build left a valid index: the test needs an invalid one")
	}

	if err := postgres.Migrate(ctx, dsn, log, migrations.All...); err != nil {
		t.Fatal(err)
	}
	if ok, definition := valid(); !ok || !strings.Contains(definition, "(late_check_at) WHERE (late_check_at IS NOT NULL)") {
		t.Errorf("after the migration ran again: valid %t, %s; want the valid index on late_check_at", ok, definition)
	}
}
