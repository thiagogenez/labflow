package order

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/thiagogenez/labflow/libs/go/outbox"
)

var errNotFound = errors.New("order not found")

// Store persists the catalogue, orders and the outbox.
type Store struct{ pool *pgxpool.Pool }

// NewStore wraps a pool.
func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// catalogueLockID serialises catalogue imports.
const catalogueLockID = 7_271_012

// ImportResult counts what an import changed.
type ImportResult struct{ Changed, Unchanged, Retired int }

const productColumns = `sku, name, unit_price_gross, tax_rate_bps, weight_grams`

// ImportProducts makes the products on sale exactly the given ones, in one
// transaction (D68): it upserts them by SKU, puts a retired one back on sale,
// and retires the rest, which stay for their past orders. Changed counts the
// products inserted or updated.
func (s *Store) ImportProducts(ctx context.Context, products []Product) (ImportResult, error) {
	var res ImportResult
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// Two concurrent imports would each retire nothing the other inserts.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, catalogueLockID); err != nil {
			return err
		}
		skus := make([]string, len(products))
		for i, p := range products {
			skus[i] = p.SKU
			tag, err := tx.Exec(ctx, `INSERT INTO products (`+productColumns+`) VALUES ($1, $2, $3, $4, $5)
				ON CONFLICT (sku) DO UPDATE SET name = excluded.name, unit_price_gross = excluded.unit_price_gross,
					tax_rate_bps = excluded.tax_rate_bps, weight_grams = excluded.weight_grams, retired_at = NULL, updated_at = now()
				WHERE (products.name, products.unit_price_gross, products.tax_rate_bps, products.weight_grams, products.retired_at)
					IS DISTINCT FROM (excluded.name, excluded.unit_price_gross, excluded.tax_rate_bps, excluded.weight_grams, NULL)`,
				p.SKU, p.Name, p.UnitPriceGross, p.TaxRateBps, p.WeightGrams)
			if err != nil {
				return fmt.Errorf("product %s: %w", p.SKU, err)
			}
			res.Changed += int(tag.RowsAffected())
		}
		res.Unchanged = len(products) - res.Changed
		tag, err := tx.Exec(ctx, `UPDATE products SET retired_at = now(), updated_at = now()
			WHERE retired_at IS NULL AND sku <> ALL($1)`, skus)
		res.Retired = int(tag.RowsAffected())
		return err
	})
	return res, err
}

// Products returns the products on sale, ordered by SKU.
func (s *Store) Products(ctx context.Context) ([]Product, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+productColumns+` FROM products WHERE retired_at IS NULL ORDER BY sku`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Product])
}

// ProductsBySKU returns the products on sale among the SKUs.
func (s *Store) ProductsBySKU(ctx context.Context, skus []string) (map[string]Product, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+productColumns+` FROM products WHERE sku = ANY($1) AND retired_at IS NULL`, skus)
	if err != nil {
		return nil, err
	}
	list, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Product])
	if err != nil {
		return nil, err
	}
	byKey := make(map[string]Product, len(list))
	for _, p := range list {
		byKey[p.SKU] = p
	}
	return byKey, nil
}

// Create stores a new pending order under the idempotency key with the
// request's fingerprint (D66). It reports false when the key already has an
// order, for example from a concurrent retry; the caller then resumes that one.
func (s *Store) Create(ctx context.Context, key string, requestHash []byte, o *Order) (bool, error) {
	created := false
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `INSERT INTO orders (id, idempotency_key, request_hash, status, email, first_name, last_name,
				address_line1, address_line2, postal_code, city, country,
				shipping_zone, shipping_speed, shipping_rate_source, shipping_net, shipping_tax, shipping_gross,
				net_total, tax_total, gross_total, payment_token, checkout_traceparent)
			VALUES ($1, $2, $3, 'pending_payment', $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, NULLIF($22, ''))
			ON CONFLICT (idempotency_key) DO NOTHING RETURNING created_at`,
			o.ID, key, requestHash, o.Customer.Email, o.Customer.FirstName, o.Customer.LastName,
			o.Address.Line1, o.Address.Line2, o.Address.PostalCode, o.Address.City, o.Address.Country,
			o.Priced.Shipping.Zone, o.Priced.Shipping.Speed, o.Priced.Shipping.RateSource, o.Priced.Shipping.Net, o.Priced.Shipping.Tax, o.Priced.Shipping.Gross,
			o.Priced.Totals.Net, o.Priced.Totals.Tax, o.Priced.Totals.Gross, o.PaymentToken, o.TraceParent,
		).Scan(&o.CreatedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		o.Status, created = StatusPendingPayment, true
		lines := make([][]any, len(o.Priced.Lines))
		for i, l := range o.Priced.Lines {
			lines[i] = []any{o.ID, l.Number, l.SKU, l.Name, l.Quantity, l.UnitPriceGross, l.TaxRateBps, l.Net, l.Tax, l.Gross}
		}
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"order_lines"},
			[]string{"order_id", "line_number", "sku", "name", "quantity", "unit_price_gross", "tax_rate_bps", "net_amount", "tax_amount", "gross_amount"},
			pgx.CopyFromRows(lines)); err != nil {
			return err
		}
		taxes := make([][]any, len(o.Priced.Shipping.TaxBreakdown))
		for i, t := range o.Priced.Shipping.TaxBreakdown {
			taxes[i] = []any{o.ID, t.TaxRateBps, t.Net, t.Tax, t.Gross}
		}
		_, err = tx.CopyFrom(ctx, pgx.Identifier{"order_shipping_taxes"},
			[]string{"order_id", "tax_rate_bps", "net_amount", "tax_amount", "gross_amount"}, pgx.CopyFromRows(taxes))
		return err
	})
	return created, err
}

const orderColumns = `id::text, status, email, first_name, last_name, address_line1, address_line2, postal_code, city, country,
	shipping_zone, shipping_speed, shipping_rate_source, shipping_net, shipping_tax, shipping_gross,
	net_total, tax_total, gross_total, payment_token, coalesce(decline_code, ''), created_at, coalesce(checkout_traceparent, ''),
	late_charge_refund_amount, late_charge_refunded_at`

// ByKey returns the order an idempotency key belongs to, with the fingerprint
// of the request that created it.
func (s *Store) ByKey(ctx context.Context, key string) (Order, []byte, error) {
	var hash []byte
	o, err := s.load(ctx, `SELECT `+orderColumns+`, request_hash FROM orders WHERE idempotency_key = $1`, key, &hash)
	return o, hash, err
}

// Get returns an order with its lines and shipping taxes.
func (s *Store) Get(ctx context.Context, id string) (Order, error) {
	return s.load(ctx, `SELECT `+orderColumns+` FROM orders WHERE id = $1`, id)
}

func (s *Store) load(ctx context.Context, query, arg string, extra ...any) (Order, error) {
	o := Order{Priced: Priced{Currency: currency}}
	var refunded *int64
	var refundedAt *time.Time
	dest := append([]any{&o.ID, &o.Status, &o.Customer.Email, &o.Customer.FirstName, &o.Customer.LastName,
		&o.Address.Line1, &o.Address.Line2, &o.Address.PostalCode, &o.Address.City, &o.Address.Country,
		&o.Priced.Shipping.Zone, &o.Priced.Shipping.Speed, &o.Priced.Shipping.RateSource, &o.Priced.Shipping.Net, &o.Priced.Shipping.Tax, &o.Priced.Shipping.Gross,
		&o.Priced.Totals.Net, &o.Priced.Totals.Tax, &o.Priced.Totals.Gross, &o.PaymentToken, &o.DeclineCode, &o.CreatedAt, &o.TraceParent,
		&refunded, &refundedAt}, extra...)
	if err := s.pool.QueryRow(ctx, query, arg).Scan(dest...); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Order{}, errNotFound
		}
		return Order{}, err
	}
	if refunded != nil && refundedAt != nil {
		o.LateChargeRefund = &LateChargeRefund{Amount: *refunded, RefundedAt: *refundedAt}
	}
	rows, err := s.pool.Query(ctx, `SELECT line_number, sku, name, quantity, unit_price_gross, tax_rate_bps,
		net_amount, tax_amount, gross_amount FROM order_lines WHERE order_id = $1 ORDER BY line_number`, o.ID)
	if err != nil {
		return Order{}, err
	}
	if o.Priced.Lines, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (Line, error) {
		var l Line
		err := row.Scan(&l.Number, &l.SKU, &l.Name, &l.Quantity, &l.UnitPriceGross, &l.TaxRateBps, &l.Net, &l.Tax, &l.Gross)
		return l, err
	}); err != nil {
		return Order{}, err
	}
	rows, err = s.pool.Query(ctx, `SELECT tax_rate_bps, net_amount, tax_amount, gross_amount
		FROM order_shipping_taxes WHERE order_id = $1 ORDER BY tax_rate_bps DESC`, o.ID)
	if err != nil {
		return Order{}, err
	}
	o.Priced.Shipping.TaxBreakdown, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (TaxedAmounts, error) {
		var t TaxedAmounts
		err := row.Scan(&t.TaxRateBps, &t.Net, &t.Tax, &t.Gross)
		return t, err
	})
	return o, err
}

// ClaimDue takes the pending order most overdue for a reconciliation and
// returns its ID. Claiming it schedules its next reconciliation, which is
// also the lease that keeps other replicas away, and ClaimDue returns how
// long that is. Before the order's give-up time, giveUpAfter after its
// creation, the lease is twice as long after each claim, from 30 seconds up
// to reconcileMaxWait, and ends at the give-up time at the latest, so the
// cancellation is asked on time. From the give-up time on it is
// reconcileMaxWait.
func (s *Store) ClaimDue(ctx context.Context, now time.Time, giveUpAfter time.Duration) (orderID string, lease time.Duration, claimed bool, err error) {
	var seconds float64
	// The exponent is bounded against overflow only, so the count can grow
	// without end; reconcileMaxWait is the cap.
	err = s.pool.QueryRow(ctx, `UPDATE orders SET reconciliations = reconciliations + 1,
			reconcile_at = CASE WHEN created_at + make_interval(secs => $4) <= $1::timestamptz
				THEN $1::timestamptz + make_interval(secs => $3)
				ELSE least(
					$1::timestamptz + make_interval(secs => least($3::float8, $2::float8 * power(2, least(reconciliations + 1, 30)))),
					created_at + make_interval(secs => $4))
				END
		WHERE id = (
			SELECT id FROM orders WHERE status = 'pending_payment' AND reconcile_at <= $1
			ORDER BY reconcile_at LIMIT 1 FOR UPDATE SKIP LOCKED)
		RETURNING id::text, extract(epoch FROM reconcile_at - $1::timestamptz)::float8`,
		now, reconcileFirstWait.Seconds(), reconcileMaxWait.Seconds(), giveUpAfter.Seconds()).Scan(&orderID, &seconds)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", 0, false, nil
	}
	if err != nil {
		return "", 0, false, err
	}
	return orderID, time.Duration(seconds * float64(time.Second)), true, nil
}

// MarkPaid records a pending order as paid and writes its order.placed event to
// the outbox in the same transaction (D48, D51). It reports false when the
// order was no longer pending, for example because a concurrent retry got there
// first.
func (s *Store) MarkPaid(ctx context.Context, orderID, eventID string, payload []byte) (bool, error) {
	changed := false
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE orders SET status = 'paid', updated_at = now()
			WHERE id = $1 AND status = 'pending_payment'`, orderID)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		changed = true
		return outbox.Write(ctx, tx, outbox.Event{ID: eventID, Topic: outboxTopic, AggregateID: orderID, Type: TypeOrderPlaced, Payload: payload})
	})
	return changed && err == nil, err
}

// MarkFailed records a pending order whose payment failed, with the
// provider's decline code if it declined, and writes the order's
// order.payment_failed event, if one is given, to the outbox in the same
// transaction (D48, D51). Checkout gives none: the customer saw the decline.
// It reports false when the order was no longer pending.
func (s *Store) MarkFailed(ctx context.Context, orderID, declineCode string, e *outbox.Event) (bool, error) {
	changed := false
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE orders SET status = 'payment_failed', decline_code = NULLIF($2, ''), updated_at = now()
			WHERE id = $1 AND status = 'pending_payment'`, orderID, declineCode)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		changed = true
		if e == nil {
			return nil
		}
		return outbox.Write(ctx, tx, *e)
	})
	return changed && err == nil, err
}

// eventError is a failure to build an event inside a transaction: not the
// database's, whatever it wraps.
type eventError struct{ error }

func (e eventError) Unwrap() error { return e.error }

// refundVerdict is what RecordLateChargeRefund found the refund to be.
type refundVerdict int

const (
	// refundRefused: the refund is not this order's to record, and never
	// will be: no such order, one that is paid or failed by a decline, or
	// another amount.
	refundRefused refundVerdict = iota
	// refundRecorded: recorded by this call.
	refundRecorded
	// refundDuplicate: the order already holds its refund.
	refundDuplicate
	// refundPending: the order is still pending, so its failure is not
	// recorded yet.
	refundPending
)

// RecordLateChargeRefund records, on an order that failed for lack of a
// payment confirmation, that the charge its provider made after all was
// refunded: the amount, which must be the order's total, and when (D50,
// D51). In the same transaction it writes to the outbox the event that
// event builds for the order's customer, so one refund is one event. It
// decides under the order's row lock, so replicas handling the same event
// take turns, and it never touches the order's status.
func (s *Store) RecordLateChargeRefund(ctx context.Context, orderID string, amount int64, refundedAt time.Time,
	event func(Customer) (outbox.Event, error)) (refundVerdict, error) {
	verdict := refundRefused
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var status, declineCode string
		var total int64
		var recorded bool
		var customer Customer
		err := tx.QueryRow(ctx, `SELECT status, coalesce(decline_code, ''), gross_total, late_charge_refunded_at IS NOT NULL, email, first_name
			FROM orders WHERE id = $1 FOR UPDATE`, orderID).Scan(&status, &declineCode, &total, &recorded, &customer.Email, &customer.FirstName)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return nil
		case err != nil:
			return err
		case recorded:
			verdict = refundDuplicate
			return nil
		case status == StatusPendingPayment:
			verdict = refundPending
			return nil
		case status != StatusPaymentFailed || declineCode != "" || total != amount:
			return nil
		}
		if _, err := tx.Exec(ctx, `UPDATE orders SET late_charge_refund_amount = $2, late_charge_refunded_at = $3, updated_at = now()
			WHERE id = $1`, orderID, amount, refundedAt); err != nil {
			return err
		}
		e, err := event(customer)
		if err != nil {
			return eventError{err}
		}
		if err := outbox.Write(ctx, tx, e); err != nil {
			return err
		}
		verdict = refundRecorded
		return nil
	})
	if err != nil {
		return refundRefused, err
	}
	return verdict, nil
}

var (
	pendingOrders = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "orders_pending_payment",
		Help: "Orders waiting for their payment outcome; the reconciler follows each to an end.",
	})
	oldestPending = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "orders_pending_payment_oldest_age_seconds",
		Help: "Age of the oldest order waiting for its payment outcome.",
	})
)

// RunPendingGauge measures the orders left pending every interval until ctx
// ends, so a stranded payment shows up on dashboards.
func (s *Store) RunPendingGauge(ctx context.Context, interval time.Duration, log *slog.Logger) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		var n int
		var age float64
		err := s.pool.QueryRow(ctx, `SELECT count(*), coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8
			FROM orders WHERE status = 'pending_payment'`).Scan(&n, &age)
		if err != nil && ctx.Err() == nil {
			log.WarnContext(ctx, "measure pending orders failed", "error", err)
		} else if err == nil {
			pendingOrders.Set(float64(n))
			oldestPending.Set(age)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
