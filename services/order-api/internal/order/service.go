package order

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	checkouts = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "order_checkouts_total",
		Help: "Checkout requests that reached the payment step, by outcome: paid, declined, pending at the provider, or unknown (payment-api unreachable or inconsistent).",
	}, []string{"outcome"})
	priceChanges = promauto.NewCounter(prometheus.CounterOpts{
		Name: "order_price_changes_total",
		Help: "Checkouts refused because the total differed from the one the customer was shown.",
	})
	errUnknownSKU = errors.New("unknown SKU")
	// errKeyReused means the idempotency key already belongs to a different order.
	errKeyReused = errors.New("the idempotency key was used for a different order")
)

// errPriceChanged carries the current quote when the total differs from the
// one the customer was shown (D66).
type errPriceChanged struct{ quote Priced }

func (e *errPriceChanged) Error() string {
	return "the total differs from the one the customer was shown"
}

// QuoteRequest is what pricing needs: no personal data.
type QuoteRequest struct {
	Country string `json:"shipping_country"`
	Speed   string `json:"shipping_speed"`
	Items   []Item `json:"lines"`
}

// CheckoutRequest is what the customer submits; prices come from the catalogue.
type CheckoutRequest struct {
	Customer      Customer `json:"customer"`
	Address       Address  `json:"shipping_address"`
	Speed         string   `json:"shipping_speed"`
	Items         []Item   `json:"lines"`
	PaymentToken  string   `json:"payment_token"`
	ExpectedTotal int64    `json:"expected_total"`
}

// Service runs checkout.
type Service struct {
	store    *Store
	payments *Payments
	quotes   *ShippingQuotes
	rates    FlatRates
	log      *slog.Logger
	// giveUpAfter is how long after an order's creation the reconciler stops
	// waiting for its payment and has it cancelled (D51).
	giveUpAfter time.Duration
	// now is the reconciler's clock; tests move it instead of waiting.
	now func() time.Time
}

// NewService wires the store, the payment-api and shipping-api clients, the
// flat rates and the reconciler's give-up time.
func NewService(store *Store, payments *Payments, quotes *ShippingQuotes, rates FlatRates, giveUpAfter time.Duration, log *slog.Logger) *Service {
	// Every outcome is exported as 0 before it first happens, so an alert on
	// its increase sees the first one too.
	for _, outcome := range []string{outcomePaid, outcomeFailed, outcomePending, outcomeMismatch, outcomeUnknown} {
		reconciliations.WithLabelValues(outcome)
	}
	for _, outcome := range []string{refundOutcomeRecorded, refundOutcomeDuplicate, refundOutcomeWaiting, refundOutcomeRejected, refundOutcomeExpired} {
		lateChargeRefunds.WithLabelValues(outcome)
	}
	return &Service{store: store, payments: payments, quotes: quotes, rates: rates, giveUpAfter: giveUpAfter, log: log, now: time.Now}
}

// Quote prices the items for a destination, storing nothing. Shipping costs
// what shipping-api quotes, or the flat rate when it gives no usable answer
// in time (D55). Checkout prices through here too, so both fall back alike.
func (s *Service) Quote(ctx context.Context, req QuoteRequest) (Priced, error) {
	skus := make([]string, len(req.Items))
	for i, it := range req.Items {
		skus[i] = it.SKU
	}
	products, err := s.store.ProductsBySKU(ctx, skus)
	if err != nil {
		return Priced{}, err
	}
	return price(req.Items, products, req.Country, req.Speed, func(zone, speed string, grams int64) (int64, string) {
		if gross, err := s.quotes.Gross(ctx, zone, speed, grams); err == nil {
			return gross, RateSourceQuote
		}
		return s.rates.flat(zone, speed, grams)
	})
}

// Checkout records the order under the idempotency key and charges it unless
// it is already settled. fingerprint is the idempotency middleware's, so both
// judge "the same request" alike. A retry with the same key resumes the same
// order, so a lost response never charges twice; a new order is priced first
// and refused, uncharged, when its total is not the one the customer was
// shown (D66).
func (s *Service) Checkout(ctx context.Context, key string, fingerprint []byte, req CheckoutRequest) (Order, error) {
	o, storedFingerprint, err := s.store.ByKey(ctx, key)
	if errors.Is(err, errNotFound) {
		o, storedFingerprint, err = s.create(ctx, key, fingerprint, req)
	}
	if err != nil {
		return Order{}, err
	}
	if !bytes.Equal(storedFingerprint, fingerprint) {
		return Order{}, errKeyReused
	}
	if o.Status != StatusPendingPayment {
		return o, nil
	}
	// At or past the give-up time no charge is sent, from here either: the
	// reconciler has the payment cancelled, and the order stays pending
	// until payment-api answers that (D51).
	if s.givenUp(o) {
		s.log.InfoContext(ctx, "checkout repeated at or past the give-up time; no charge sent, the order stays pending for the reconciler", "order_id", o.ID)
		return o, nil
	}
	o, err = s.pay(ctx, o)
	if err != nil {
		return Order{}, fmt.Errorf("order %s: %w", o.ID, err)
	}
	return o, nil
}

func (s *Service) create(ctx context.Context, key string, fingerprint []byte, req CheckoutRequest) (Order, []byte, error) {
	priced, err := s.Quote(ctx, QuoteRequest{Country: req.Address.Country, Speed: req.Speed, Items: req.Items})
	if err != nil {
		return Order{}, nil, err
	}
	if priced.Totals.Gross != req.ExpectedTotal {
		priceChanges.Inc()
		return Order{}, nil, &errPriceChanged{quote: priced}
	}
	o := Order{ID: uuid.Must(uuid.NewV7()).String(), Customer: req.Customer, Address: req.Address,
		Priced: priced, PaymentToken: req.PaymentToken, TraceParent: traceParent(ctx)}
	created, err := s.store.Create(ctx, key, fingerprint, &o)
	if err != nil || created {
		return o, fingerprint, err
	}
	// A concurrent request with the same key created the order first.
	return s.store.ByKey(ctx, key)
}

// pay charges a pending order and records the outcome. It returns the order
// as stored, unchanged when the outcome is unknown.
func (s *Service) pay(ctx context.Context, o Order) (Order, error) {
	// The charge request is given up at the order's give-up time, so none is
	// still being sent after it; recording an answer already received is not.
	charging, cancel := context.WithTimeout(ctx, o.CreatedAt.Add(s.giveUpAfter).Sub(s.now()))
	res, err := s.payments.Pay(charging, o)
	cancel()
	switch {
	case errors.Is(err, errUnknownOutcome):
		checkouts.WithLabelValues(outcomeUnknown).Inc()
		s.log.WarnContext(ctx, "payment outcome unknown; the order stays pending", "order_id", o.ID, "error", err)
		return o, nil
	case err != nil:
		return o, err
	}
	checkouts.WithLabelValues(res.Outcome).Inc()
	switch res.Outcome {
	case outcomePaid:
		if err := s.markPaid(ctx, o); err != nil {
			return o, err
		}
	case outcomeDeclined:
		changed, err := s.store.MarkFailed(ctx, o.ID, res.DeclineCode, nil)
		if err != nil {
			return o, err
		}
		if changed {
			s.log.InfoContext(ctx, "order payment declined", "order_id", o.ID, "decline_code", res.DeclineCode)
		}
	case outcomePending:
		s.log.InfoContext(ctx, "payment pending at the provider; the order stays pending until reconciled", "order_id", o.ID)
		return o, nil
	}
	// Read back: a concurrent retry may have settled the order first.
	return s.store.Get(ctx, o.ID)
}

// markPaid records a pending order as paid, with its order.placed event.
func (s *Service) markPaid(ctx context.Context, o Order) error {
	eventID, payload, err := placedEvent(ctx, o)
	if err != nil {
		return err
	}
	changed, err := s.store.MarkPaid(ctx, o.ID, eventID, payload)
	if changed {
		s.log.InfoContext(ctx, "order paid", "order_id", o.ID, "event_id", eventID)
	}
	return err
}

// Get returns an order.
func (s *Service) Get(ctx context.Context, id string) (Order, error) {
	return s.store.Get(ctx, id)
}

// Products returns the products on sale.
func (s *Service) Products(ctx context.Context) ([]Product, error) {
	return s.store.Products(ctx)
}
