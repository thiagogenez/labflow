package psp

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/thiagogenez/labflow/services/psp-simulator/internal/card"
)

// Charge and refund statuses; only a charge can be canceled.
const (
	StatusPending   = "pending"
	StatusSucceeded = "succeeded"
	StatusFailed    = "failed"
	StatusCanceled  = "canceled"
)

const (
	// The only decline the simulator produces.
	declineCode = "insufficient_funds"
	// The only refund failure the simulator produces.
	refundFailureCode = "expired_or_canceled_card"
	// settleDue settles the charge $1 once its time has come: a pending
	// charge always, and a canceled one only if it was paid with a card of the
	// outcome $3, which imitates a provider that reports a capture after
	// acknowledging the cancellation. $2 is the failure code of a charge that
	// settles as failed.
	settleDue = `UPDATE charges c
		SET status = c.resolves_to,
		    failure_code = CASE WHEN c.resolves_to = 'failed' THEN $2 END
		FROM tokens t
		WHERE c.id = $1 AND t.id = c.token_id AND c.resolve_at <= now()
		  AND (c.status = 'pending' OR (c.status = 'canceled' AND t.outcome = $3))`
)

var (
	errUnknownToken  = errors.New("unknown token")
	errTokenUsed     = errors.New("token already used")
	errKeyReused     = errors.New("idempotency key already used for a different request")
	errNotFound      = errors.New("not found")
	errNotRefundable = errors.New("only a succeeded charge can be refunded")
	errExceedsCharge = errors.New("refunds would exceed the charge")
)

// Token is a single-use reference to a card.
type Token struct {
	ID      string    `json:"id"`
	Object  string    `json:"object"`
	Card    TokenCard `json:"card"`
	Created time.Time `json:"created"`
}

// TokenCard is the part of the card a merchant may see.
type TokenCard struct {
	Brand card.Brand `json:"brand"`
	Last4 string     `json:"last4"`
}

// Charge is a payment attempt on a token.
type Charge struct {
	ID          string            `json:"id"`
	Object      string            `json:"object"`
	Amount      int64             `json:"amount"`
	Currency    string            `json:"currency"`
	Status      string            `json:"status"`
	FailureCode string            `json:"failure_code,omitempty"`
	Metadata    map[string]string `json:"metadata"`
	Created     time.Time         `json:"created"`
}

// ChargeRequest is a merchant's request to charge a token.
type ChargeRequest struct {
	Token          string
	IdempotencyKey string
	Amount         int64
	Currency       string
	Metadata       map[string]string
}

// Refund returns part or all of a succeeded charge to the card.
type Refund struct {
	ID          string    `json:"id"`
	Object      string    `json:"object"`
	Charge      string    `json:"charge"`
	Amount      int64     `json:"amount"`
	Currency    string    `json:"currency"`
	Status      string    `json:"status"`
	FailureCode string    `json:"failure_code,omitempty"`
	Created     time.Time `json:"created"`
}

// RefundRequest is a merchant's request to refund a charge.
type RefundRequest struct {
	Charge         string
	IdempotencyKey string
	Amount         int64
}

// Store persists tokens, charges and refunds.
type Store struct{ pool *pgxpool.Pool }

// NewStore wraps a pool.
func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// CreateToken stores the card and returns its token.
func (s *Store) CreateToken(ctx context.Context, c card.Card) (Token, error) {
	t := Token{ID: "tok_" + rand.Text(), Object: "token", Card: TokenCard{Brand: c.Brand, Last4: c.Last4}}
	err := s.pool.QueryRow(ctx, `INSERT INTO tokens (id, brand, last4, outcome) VALUES ($1, $2, $3, $4)
		RETURNING created_at`, t.ID, c.Brand, c.Last4, c.Outcome).Scan(&t.Created)
	return t, err
}

// Outcome returns what a charge on the token will do.
func (s *Store) Outcome(ctx context.Context, tokenID string) (card.Outcome, error) {
	var o card.Outcome
	err := s.pool.QueryRow(ctx, `SELECT outcome FROM tokens WHERE id = $1`, tokenID).Scan(&o)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", errUnknownToken
	}
	return o, err
}

// CreateCharge charges the token once and reports whether it created the
// charge. Repeating the same request with the same idempotency key returns
// the charge it created, even after the HTTP idempotency record expired; the
// key with a different request fails with errKeyReused, and another key on a
// used token with errTokenUsed.
func (s *Store) CreateCharge(ctx context.Context, req ChargeRequest, outcome card.Outcome, pendingDelay time.Duration) (Charge, bool, error) {
	c := Charge{ID: "ch_" + rand.Text(), Object: "charge", Amount: req.Amount, Currency: req.Currency, Metadata: req.Metadata}
	var resolvesTo *string
	switch outcome {
	case card.Decline:
		c.Status, c.FailureCode = StatusFailed, declineCode
	case card.Pending, card.PendingDecline, card.PendingUncancelable, card.PendingLate:
		c.Status = StatusPending
		final := StatusSucceeded
		if outcome == card.PendingDecline {
			final = StatusFailed
		}
		resolvesTo = &final
	default:
		c.Status = StatusSucceeded
	}
	if c.Metadata == nil {
		c.Metadata = map[string]string{}
	}
	meta, err := json.Marshal(c.Metadata)
	if err != nil {
		return Charge{}, false, err
	}
	err = s.pool.QueryRow(ctx, `INSERT INTO charges
		(id, token_id, idempotency_key, amount, currency, status, failure_code, resolves_to, resolve_at, metadata)
		VALUES ($1, $2, $3, $4, $5, $6, NULLIF($7, ''), $8, now() + make_interval(secs => $9), $10)
		ON CONFLICT DO NOTHING RETURNING created_at`,
		c.ID, req.Token, req.IdempotencyKey, req.Amount, req.Currency, c.Status, c.FailureCode,
		resolvesTo, pendingDelay.Seconds(), meta).Scan(&c.Created)
	if !errors.Is(err, pgx.ErrNoRows) {
		return c, err == nil, err
	}
	var id string
	var same bool
	err = s.pool.QueryRow(ctx, `SELECT id, token_id = $2 AND amount = $3 AND currency = $4 AND metadata = $5::jsonb
		FROM charges WHERE idempotency_key = $1`,
		req.IdempotencyKey, req.Token, req.Amount, req.Currency, meta).Scan(&id, &same)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return Charge{}, false, errTokenUsed
	case err != nil:
		return Charge{}, false, err
	case !same:
		return Charge{}, false, errKeyReused
	}
	existing, err := s.Charge(ctx, id)
	return existing, false, err
}

// Charge returns a charge, settling it first if its time has come (see settleDue).
func (s *Store) Charge(ctx context.Context, id string) (Charge, error) {
	if _, err := s.pool.Exec(ctx, settleDue, id, declineCode, card.PendingLate); err != nil {
		return Charge{}, err
	}
	c := Charge{Object: "charge"}
	var failure *string
	var meta []byte
	err := s.pool.QueryRow(ctx, `SELECT id, amount, currency, status, failure_code, metadata, created_at
		FROM charges WHERE id = $1`, id).Scan(&c.ID, &c.Amount, &c.Currency, &c.Status, &failure, &meta, &c.Created)
	if errors.Is(err, pgx.ErrNoRows) {
		return Charge{}, errNotFound
	}
	if err != nil {
		return Charge{}, err
	}
	if failure != nil {
		c.FailureCode = *failure
	}
	if err := json.Unmarshal(meta, &c.Metadata); err != nil {
		return Charge{}, err
	}
	return c, nil
}

// CancelCharge cancels the charge if it is pending, not yet due to settle and
// not paid with a card whose charges cannot be canceled. It returns the charge
// as it then stands, settled first if its time had come, and whether this
// call canceled it. A canceled charge never settles, except one paid with a
// card.PendingLate card (see settleDue).
func (s *Store) CancelCharge(ctx context.Context, id string) (Charge, bool, error) {
	tag, err := s.pool.Exec(ctx, `UPDATE charges c SET status = 'canceled' FROM tokens t
		WHERE c.id = $1 AND t.id = c.token_id AND c.status = 'pending' AND c.resolve_at > now() AND t.outcome <> $2`,
		id, card.PendingUncancelable)
	if err != nil {
		return Charge{}, false, err
	}
	c, err := s.Charge(ctx, id)
	return c, tag.RowsAffected() == 1, err
}

// CreateRefund refunds part or all of a succeeded charge and reports whether
// it created the refund. The card that paid the charge decides the refund's
// status. Repeating the same request with the same idempotency key returns
// the refund it created, and the key with a different request fails with
// errKeyReused, as for a charge. An unknown charge fails with errNotFound,
// one that has not succeeded with errNotRefundable, and a refund that would
// take the charge's refunds beyond its amount with errExceedsCharge.
func (s *Store) CreateRefund(ctx context.Context, req RefundRequest, pendingDelay time.Duration) (Refund, bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Refund{}, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }() // a no-op after Commit

	if _, err := tx.Exec(ctx, settleDue, req.Charge, declineCode, card.PendingLate); err != nil {
		return Refund{}, false, err
	}
	// The row lock makes the refunds of one charge run one at a time, so two
	// of them cannot both fit the same remaining amount.
	r := Refund{ID: "re_" + rand.Text(), Object: "refund", Charge: req.Charge, Amount: req.Amount}
	var chargeAmount int64
	var chargeStatus string
	var outcome card.Outcome
	err = tx.QueryRow(ctx, `SELECT c.amount, c.currency, c.status, t.outcome
		FROM charges c JOIN tokens t ON t.id = c.token_id WHERE c.id = $1 FOR UPDATE OF c`,
		req.Charge).Scan(&chargeAmount, &r.Currency, &chargeStatus, &outcome)
	if errors.Is(err, pgx.ErrNoRows) {
		return Refund{}, false, errNotFound
	}
	if err != nil {
		return Refund{}, false, err
	}

	var id string
	var same bool
	err = tx.QueryRow(ctx, `SELECT id, charge_id = $2 AND amount = $3 FROM refunds WHERE idempotency_key = $1`,
		req.IdempotencyKey, req.Charge, req.Amount).Scan(&id, &same)
	switch {
	case err == nil && !same:
		return Refund{}, false, errKeyReused
	case err == nil:
		// Released first: the read below uses another connection.
		if err := tx.Rollback(ctx); err != nil {
			return Refund{}, false, err
		}
		existing, err := s.Refund(ctx, id)
		return existing, false, err
	case !errors.Is(err, pgx.ErrNoRows):
		return Refund{}, false, err
	}

	if chargeStatus != StatusSucceeded {
		return Refund{}, false, errNotRefundable
	}
	var refunded int64
	if err := tx.QueryRow(ctx, `SELECT COALESCE(sum(amount), 0) FROM refunds WHERE charge_id = $1 AND status <> 'failed'`,
		req.Charge).Scan(&refunded); err != nil {
		return Refund{}, false, err
	}
	if req.Amount > chargeAmount-refunded {
		return Refund{}, false, errExceedsCharge
	}

	switch outcome {
	case card.RefundPending:
		r.Status = StatusPending
	case card.RefundFailed:
		r.Status, r.FailureCode = StatusFailed, refundFailureCode
	default:
		r.Status = StatusSucceeded
	}
	// Since the lookup above, only a request for another charge can have
	// taken this key: this charge's lock holds back every other.
	err = tx.QueryRow(ctx, `INSERT INTO refunds (id, charge_id, idempotency_key, amount, status, failure_code, resolve_at)
		VALUES ($1, $2, $3, $4, $5, NULLIF($6, ''), now() + make_interval(secs => $7))
		ON CONFLICT (idempotency_key) DO NOTHING RETURNING created_at`,
		r.ID, req.Charge, req.IdempotencyKey, req.Amount, r.Status, r.FailureCode, pendingDelay.Seconds()).Scan(&r.Created)
	if errors.Is(err, pgx.ErrNoRows) {
		return Refund{}, false, errKeyReused
	}
	if err != nil {
		return Refund{}, false, err
	}
	return r, true, tx.Commit(ctx)
}

// Refund returns a refund, completing it first if it was pending and its time has come.
func (s *Store) Refund(ctx context.Context, id string) (Refund, error) {
	if _, err := s.pool.Exec(ctx, `UPDATE refunds SET status = 'succeeded'
		WHERE id = $1 AND status = 'pending' AND resolve_at <= now()`, id); err != nil {
		return Refund{}, err
	}
	r := Refund{Object: "refund"}
	var failure *string
	err := s.pool.QueryRow(ctx, `SELECT r.id, r.charge_id, r.amount, c.currency, r.status, r.failure_code, r.created_at
		FROM refunds r JOIN charges c ON c.id = r.charge_id WHERE r.id = $1`,
		id).Scan(&r.ID, &r.Charge, &r.Amount, &r.Currency, &r.Status, &failure, &r.Created)
	if errors.Is(err, pgx.ErrNoRows) {
		return Refund{}, errNotFound
	}
	if failure != nil {
		r.FailureCode = *failure
	}
	return r, err
}
