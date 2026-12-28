package payment

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/thiagogenez/labflow/libs/go/outbox"
)

// Payment statuses. A cancelled payment was never charged, or its charge was
// cancelled at the provider; the provider spells it "canceled".
const (
	StatusPending   = "pending"
	StatusSucceeded = "succeeded"
	StatusFailed    = "failed"
	StatusCancelled = "cancelled"
)

// Statuses of the refund of a late charge, a charge the provider reported as
// succeeded after it had confirmed the payment's cancellation.
const (
	// RefundRequested: the provider has not answered the refund request yet.
	RefundRequested = "requested"
	// RefundPending: the provider accepted the refund and has not settled it.
	RefundPending = "pending"
	// RefundConfirmed: the provider refunded the charge, or a person
	// confirmed that the customer has the money back.
	RefundConfirmed = "confirmed"
	// RefundNeedsAttention: a person must look. The provider refused the
	// refund, or it left the request unanswered or the refund pending for
	// too long, and may have refunded all the same.
	RefundNeedsAttention = "needs_attention"
)

var errNotFound = errors.New("not found")

// Payment is the charge for one order.
type Payment struct {
	OrderID     string
	Token       string
	Amount      int64
	Currency    string
	Status      string
	ChargeID    string
	DeclineCode string
	Attempts    int
}

// Refund is the refund of an order's late charge.
type Refund struct {
	OrderID  string
	ChargeID string
	Currency string
	// TraceParent is the trace context of the request that cancelled the payment.
	TraceParent string
	Amount      int64
	Status      string
	// RefundID is the provider's ID, known once it has answered.
	RefundID    string
	FailureCode string
	// Attempts counts the refund requests the provider left unanswered.
	Attempts int
	// Claim numbers the claim this copy was read under. A worker's write
	// applies only while it is the refund's latest claim.
	Claim int
	// CreatedAt is when the late charge was found and its refund first due.
	CreatedAt time.Time
}

// Store persists payments and the refunds of late charges.
type Store struct{ pool *pgxpool.Pool }

// NewStore wraps a pool.
func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// A payment cancelled before it was ever recorded has no token, amount or currency.
const columns = `order_id::text, coalesce(token, ''), coalesce(amount, 0), coalesce(currency::text, ''), status,
	coalesce(psp_charge_id, ''), coalesce(decline_code, ''), attempts`

func scan(row pgx.Row) (Payment, error) {
	var p Payment
	err := row.Scan(&p.OrderID, &p.Token, &p.Amount, &p.Currency, &p.Status, &p.ChargeID, &p.DeclineCode, &p.Attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return Payment{}, errNotFound
	}
	return p, err
}

// Create records a new pending payment. If the order already has one, it
// returns that payment and false.
func (s *Store) Create(ctx context.Context, p Payment) (Payment, bool, error) {
	return s.insert(ctx, p.OrderID, `INSERT INTO payments (order_id, token, amount, currency, status)
		VALUES ($1, $2, $3, $4, 'pending')`, p.OrderID, p.Token, p.Amount, p.Currency)
}

// CreateCancelled records a cancelled payment for an order that has none, so
// that a charge request arriving later finds the cancellation. If the order
// already has a payment, it returns that payment and false.
func (s *Store) CreateCancelled(ctx context.Context, orderID string, now time.Time) (Payment, bool, error) {
	return s.insert(ctx, orderID, `INSERT INTO payments (order_id, status, cancelled_at) VALUES ($1, 'cancelled', $2)`, orderID, now)
}

func (s *Store) insert(ctx context.Context, orderID, query string, args ...any) (Payment, bool, error) {
	created, err := scan(s.pool.QueryRow(ctx, query+` ON CONFLICT (order_id) DO NOTHING RETURNING `+columns, args...))
	if errors.Is(err, errNotFound) {
		existing, err := s.Get(ctx, orderID)
		return existing, false, err
	}
	return created, err == nil, err
}

// Get returns the order's payment.
func (s *Store) Get(ctx context.Context, orderID string) (Payment, error) {
	return scan(s.pool.QueryRow(ctx, `SELECT `+columns+` FROM payments WHERE order_id = $1`, orderID))
}

// Record stores the provider's answer on a pending payment and reports
// whether this call changed it. A payment that has already settled is
// returned unchanged. A cancellation is recorded with its time and the trace
// context of the request that asked for it, and its charge is read again
// after lateCheckFirst.
func (s *Store) Record(ctx context.Context, orderID string, c providerCharge, traceparent string, now time.Time) (Payment, bool, error) {
	p, err := scan(s.pool.QueryRow(ctx, `UPDATE payments
		SET status = $2, psp_charge_id = coalesce(NULLIF($3, ''), psp_charge_id),
		    decline_code = NULLIF($4, ''), updated_at = now(),
		    cancelled_at = CASE WHEN $2 = 'cancelled' THEN $5::timestamptz END,
		    cancel_traceparent = CASE WHEN $2 = 'cancelled' THEN NULLIF($6, '') END,
		    late_check_at = CASE WHEN $2 = 'cancelled' THEN $5::timestamptz + make_interval(secs => $7) END
		WHERE order_id = $1 AND status = 'pending' RETURNING `+columns,
		orderID, c.Status, c.ID, c.FailureCode, now, traceparent, lateCheckFirst.Seconds()))
	if errors.Is(err, errNotFound) {
		p, err = s.Get(ctx, orderID)
		return p, false, err
	}
	return p, err == nil, err
}

// ClaimNext takes the pending payment untouched for longest, if it has been
// untouched for lease. Touching it gives the caller lease to settle it before
// anyone may claim it again.
func (s *Store) ClaimNext(ctx context.Context, lease time.Duration) (Payment, bool, error) {
	p, err := scan(s.pool.QueryRow(ctx, `UPDATE payments SET updated_at = now(), attempts = attempts + 1
		WHERE order_id = (
			SELECT order_id FROM payments
			WHERE status = 'pending' AND updated_at < now() - make_interval(secs => $1)
			ORDER BY updated_at LIMIT 1 FOR UPDATE SKIP LOCKED)
		RETURNING `+columns, lease.Seconds()))
	if errors.Is(err, errNotFound) {
		return Payment{}, false, nil
	}
	return p, err == nil, err
}

// OldestPending returns the age of the oldest pending payment, or zero.
func (s *Store) OldestPending(ctx context.Context) (time.Duration, error) {
	var seconds float64
	err := s.pool.QueryRow(ctx, `SELECT coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8
		FROM payments WHERE status = 'pending'`).Scan(&seconds)
	return time.Duration(seconds * float64(time.Second)), err
}

// ClaimLateCheck takes the cancelled payment whose charge is most overdue for
// another read. Claiming it schedules its next read, which is also the lease
// that keeps other replicas away: twice as long after each read, from
// lateCheckFirst up to lateCheckMax, and no later than lateCheckWindow after
// the cancellation while that is still ahead. The claim never ends the
// watch: a read at or after lateCheckWindow is leased like any other, so a
// crash or a failed read leaves it due again; EndWatch and StartRefund end it.
func (s *Store) ClaimLateCheck(ctx context.Context, now time.Time) (Payment, bool, error) {
	// least ignores a NULL: past the window, only the growing interval counts.
	p, err := scan(s.pool.QueryRow(ctx, `UPDATE payments SET late_checks = late_checks + 1,
			late_check_at = least(
				$1::timestamptz + make_interval(secs => least($2::float8 * power(2, late_checks + 1), $3::float8)),
				CASE WHEN $1::timestamptz < cancelled_at + make_interval(secs => $4) THEN cancelled_at + make_interval(secs => $4) END)
		WHERE order_id = (
			SELECT order_id FROM payments WHERE late_check_at <= $1
			ORDER BY late_check_at LIMIT 1 FOR UPDATE SKIP LOCKED)
		RETURNING `+columns, now, lateCheckFirst.Seconds(), lateCheckMax.Seconds(), lateCheckWindow.Seconds()))
	if errors.Is(err, errNotFound) {
		return Payment{}, false, nil
	}
	return p, err == nil, err
}

// EndWatch stops reading a cancelled payment's charge if the payment was
// cancelled at least after ago, and reports whether it did.
func (s *Store) EndWatch(ctx context.Context, orderID string, now time.Time, after time.Duration) (bool, error) {
	tag, err := s.pool.Exec(ctx, `UPDATE payments SET late_check_at = NULL
		WHERE order_id = $1 AND late_check_at IS NOT NULL AND cancelled_at + make_interval(secs => $3) <= $2`,
		orderID, now, after.Seconds())
	return tag.RowsAffected() > 0, err
}

// RestartWatch makes a cancelled payment's charge due for a read again, and
// reports whether it did: only for a payment whose watch has ended and whose
// charge was never found paid.
func (s *Store) RestartWatch(ctx context.Context, orderID string, now time.Time) (bool, error) {
	tag, err := s.pool.Exec(ctx, `UPDATE payments p SET late_check_at = $2
		WHERE order_id = $1 AND status = 'cancelled' AND psp_charge_id IS NOT NULL AND late_check_at IS NULL
		  AND NOT EXISTS (SELECT 1 FROM late_charge_refunds r WHERE r.order_id = p.order_id)`, orderID, now)
	return tag.RowsAffected() > 0, err
}

// StartRefund records that a cancelled payment's charge succeeded after all:
// in one statement, and so one transaction, it stops reading the charge and
// creates the refund of its full amount, due now. It reports false when the
// order already has its refund.
func (s *Store) StartRefund(ctx context.Context, orderID string, now time.Time) (bool, error) {
	tag, err := s.pool.Exec(ctx, `WITH late AS (
			UPDATE payments SET late_check_at = NULL WHERE order_id = $1 AND status = 'cancelled' RETURNING order_id, amount)
		INSERT INTO late_charge_refunds (order_id, amount, status, next_attempt_at, created_at)
		SELECT order_id, amount, 'requested', $2, $2 FROM late ON CONFLICT (order_id) DO NOTHING`, orderID, now)
	return tag.RowsAffected() > 0, err
}

// refundColumns reads a Refund from late_charge_refunds r and its payment p.
const refundColumns = `r.order_id::text, p.psp_charge_id, p.currency::text, coalesce(p.cancel_traceparent, ''), r.amount, r.status,
	coalesce(r.psp_refund_id, ''), coalesce(r.failure_code, ''), r.attempts, r.claims, r.created_at`

func scanRefund(row pgx.Row) (Refund, error) {
	var r Refund
	err := row.Scan(&r.OrderID, &r.ChargeID, &r.Currency, &r.TraceParent, &r.Amount, &r.Status,
		&r.RefundID, &r.FailureCode, &r.Attempts, &r.Claim, &r.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Refund{}, errNotFound
	}
	return r, err
}

// Refund returns the order's refund of a late charge.
func (s *Store) Refund(ctx context.Context, orderID string) (Refund, error) {
	return scanRefund(s.pool.QueryRow(ctx, `SELECT `+refundColumns+`
		FROM late_charge_refunds r JOIN payments p USING (order_id) WHERE r.order_id = $1`, orderID))
}

// ClaimRefund takes the unsettled refund most overdue for a call to the
// provider and schedules its next one, which is also the lease that keeps
// other replicas away: refundRetry later for a request, refundPoll later for
// a read. The claim is numbered, and the writes of an earlier claim no
// longer apply.
func (s *Store) ClaimRefund(ctx context.Context, now time.Time) (Refund, bool, error) {
	r, err := scanRefund(s.pool.QueryRow(ctx, `UPDATE late_charge_refunds r SET claims = r.claims + 1,
			next_attempt_at = $1::timestamptz + make_interval(secs => CASE r.status WHEN 'pending' THEN $3::float8 ELSE $2::float8 END)
		FROM payments p
		WHERE p.order_id = r.order_id AND r.order_id = (
			SELECT order_id FROM late_charge_refunds WHERE next_attempt_at <= $1
			ORDER BY next_attempt_at LIMIT 1 FOR UPDATE SKIP LOCKED)
		RETURNING `+refundColumns, now, refundRetry.Seconds(), refundPoll.Seconds()))
	if errors.Is(err, errNotFound) {
		return Refund{}, false, nil
	}
	return r, err == nil, err
}

// SaveRefund stores an unsettled refund's new state, as its claimer left it:
// a refund that stays requested keeps the retry its claim scheduled, one that
// is pending is read again refundPoll after now, and any other is never
// called again. It reports false, and changes nothing, when the refund has
// settled or been claimed again meanwhile.
func (s *Store) SaveRefund(ctx context.Context, r Refund, now time.Time) (bool, error) {
	tag, err := s.pool.Exec(ctx, `UPDATE late_charge_refunds
		SET status = $2, psp_refund_id = NULLIF($3, ''), failure_code = NULLIF($4, ''), attempts = $5,
		    next_attempt_at = CASE $2 WHEN 'requested' THEN next_attempt_at WHEN 'pending' THEN $7::timestamptz END
		WHERE order_id = $1 AND claims = $6 AND status IN ('requested', 'pending')`,
		r.OrderID, r.Status, r.RefundID, r.FailureCode, r.Attempts, r.Claim, now.Add(refundPoll))
	return tag.RowsAffected() > 0, err
}

// ConfirmRefund records that the customer has the late charge back and
// writes its event to the outbox in the same transaction (D48), so the event
// exists exactly when the refund is confirmed. It applies only to the refund
// as r's holder read it, in r's status and under r's claim, and reports
// false otherwise, for example when another replica has settled the refund:
// then no event is written. by records who said so: the provider, or the
// operator who ran confirm-refund.
func (s *Store) ConfirmRefund(ctx context.Context, r Refund, by string, now time.Time, e outbox.Event) (bool, error) {
	changed := false
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE late_charge_refunds
			SET status = 'confirmed', psp_refund_id = NULLIF($2, ''), refunded_at = $3, confirmed_by = $6, next_attempt_at = NULL
			WHERE order_id = $1 AND status = $4 AND claims = $5 AND status <> 'confirmed'`,
			r.OrderID, r.RefundID, now, r.Status, r.Claim, by)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		changed = true
		return outbox.Write(ctx, tx, e)
	})
	return changed && err == nil, err
}

// RefundBacklog returns how many refunds need a person and the age of the
// oldest refund the provider has not settled, or zero.
func (s *Store) RefundBacklog(ctx context.Context, now time.Time) (needsAttention int, oldestUnsettled time.Duration, err error) {
	var seconds float64
	err = s.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status = 'needs_attention'),
			coalesce(extract(epoch FROM $1::timestamptz - min(created_at) FILTER (WHERE status IN ('requested', 'pending'))), 0)::float8
		FROM late_charge_refunds`, now).Scan(&needsAttention, &seconds)
	return needsAttention, time.Duration(seconds * float64(time.Second)), err
}
