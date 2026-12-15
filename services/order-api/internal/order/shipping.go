package order

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/sony/gobreaker/v2"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

const (
	// breakerFailures failed calls in a row open the circuit breaker, which
	// then answers without calling for breakerOpen and lets one trial call
	// through (D55).
	breakerFailures = 5
	breakerOpen     = 10 * time.Second
	// maxQuoteAmount is EUR 10 million in cents: no real shipment comes near
	// it, so a quote above it is an unusable answer like any other.
	maxQuoteAmount = 1_000_000_000
)

// Shipping quote outcomes, the order_shipping_quotes_total labels. Every one
// but quoted prices the order with the flat rate.
const (
	quoteQuoted   = "quoted"
	quoteFailed   = "failed"   // no usable answer in time
	quoteRejected = "rejected" // shipping-api answered 400: order-api built a bad request
	quoteSkipped  = "skipped"  // the circuit breaker is open: no call
)

var (
	shippingQuotes = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "order_shipping_quotes_total",
		Help: "Shipping prices asked of shipping-api, by outcome: quoted, or the flat rate after a failed call (timeout, connection error, a status other than 200 and 400, or an unusable answer), a rejected request (400) or a call skipped while the circuit breaker is open.",
	}, []string{"outcome"})
	shippingCalls = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "order_shipping_api_duration_seconds",
		Help:    "Duration of quote calls to shipping-api, by outcome.",
		Buckets: []float64{.005, .01, .025, .05, .1, .15, .25, .5},
	}, []string{"outcome"})
	// errQuoteRejected means shipping-api answered 400: order-api built a
	// request it refuses. The answer proves shipping-api is up, so the
	// circuit breaker counts it as a success.
	errQuoteRejected = errors.New("shipping-api rejected the quote request with 400")
	// errCallerGone means the caller's context ended, cancelled or past its
	// deadline. That says nothing about shipping-api, so the circuit breaker,
	// the metrics and the logs ignore the call.
	errCallerGone = errors.New("the caller went away")
)

// ShippingQuotes asks shipping-api for prices, behind a circuit breaker of
// its own: replicas do not share its state.
type ShippingQuotes struct {
	base    *url.URL
	client  *http.Client
	breaker *gobreaker.CircuitBreaker[int64]
	log     *slog.Logger
}

// NewShippingQuotes returns a client whose every call, body included, is
// bounded by timeout. It follows no redirect, so no other host can supply a
// price.
func NewShippingQuotes(base *url.URL, timeout time.Duration, log *slog.Logger) *ShippingQuotes {
	return newShippingQuotes(base, timeout, breakerOpen, log)
}

func newShippingQuotes(base *url.URL, timeout, openFor time.Duration, log *slog.Logger) *ShippingQuotes {
	// Every outcome is exported as 0 before it first happens: the alert
	// computes a ratio over the four series.
	for _, outcome := range []string{quoteQuoted, quoteFailed, quoteRejected, quoteSkipped} {
		shippingQuotes.WithLabelValues(outcome)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxResponseHeaderBytes = 16 << 10
	// Checkouts call concurrently, and the default of 2 churns connections.
	transport.MaxIdleConnsPerHost = 32
	return &ShippingQuotes{
		base: base,
		client: &http.Client{
			Timeout:   timeout,
			Transport: otelhttp.NewTransport(transport),
			// A redirect stays the 3xx it is: a failure.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		log: log,
		breaker: gobreaker.NewCircuitBreaker[int64](gobreaker.Settings{
			Name:         "shipping-api",
			Timeout:      openFor,
			ReadyToTrip:  func(c gobreaker.Counts) bool { return c.ConsecutiveFailures >= breakerFailures },
			IsSuccessful: func(err error) bool { return err == nil || errors.Is(err, errQuoteRejected) },
			IsExcluded:   func(err error) bool { return errors.Is(err, errCallerGone) },
			OnStateChange: func(_ string, from, to gobreaker.State) {
				level := slog.LevelInfo
				if to == gobreaker.StateOpen {
					level = slog.LevelWarn
				}
				log.Log(context.Background(), level, "shipping-api circuit breaker changed state", "from", from.String(), "to", to.String())
			},
		}),
	}
}

// Gross returns shipping-api's gross price for a parcel. On any error the
// caller prices with the flat rate (D55). A caller whose context ended gets
// that context's error, and the call counts nowhere.
func (s *ShippingQuotes) Gross(ctx context.Context, zone, speed string, grams int64) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, fmt.Errorf("%w: %w", errCallerGone, err)
	}
	start := time.Now()
	called := false
	gross, err := s.breaker.Execute(func() (int64, error) {
		called = true
		gross, err := s.get(ctx, zone, speed, grams)
		// A call that fails once the caller's context has ended is no verdict
		// on shipping-api: said here, before the breaker records it. The
		// client's own timeout leaves ctx live and stays a failure.
		if ctxErr := ctx.Err(); err != nil && ctxErr != nil {
			return 0, fmt.Errorf("%w: %w", errCallerGone, ctxErr)
		}
		return gross, err
	})
	outcome := quoteQuoted
	switch {
	case err == nil:
	case errors.Is(err, errCallerGone):
		return 0, err
	case !called:
		outcome = quoteSkipped
	case errors.Is(err, errQuoteRejected):
		outcome = quoteRejected
		s.log.ErrorContext(ctx, "shipping-api rejected the quote request; using the flat rate",
			"zone", zone, "speed", speed, "weight_grams", grams, "error", err)
	default:
		outcome = quoteFailed
		s.log.WarnContext(ctx, "shipping-api gave no usable quote; using the flat rate",
			"zone", zone, "speed", speed, "weight_grams", grams, "error", err)
	}
	shippingQuotes.WithLabelValues(outcome).Inc()
	if called {
		shippingCalls.WithLabelValues(outcome).Observe(time.Since(start).Seconds())
	}
	return gross, err
}

func (s *ShippingQuotes) get(ctx context.Context, zone, speed string, grams int64) (int64, error) {
	u := s.base.JoinPath("/v1/quotes")
	u.RawQuery = url.Values{"zone": {zone}, "speed": {speed}, "weight_grams": {strconv.FormatInt(grams, 10)}}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return 0, err
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }() // a failed close of a read body loses nothing
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusBadRequest:
		return 0, errQuoteRejected
	default:
		// 403, 404, 408, 429, a redirect or a 5xx: shipping-api's failure,
		// not a request order-api built wrong.
		return 0, fmt.Errorf("shipping-api returned %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return 0, fmt.Errorf("unreadable quote: %w", err)
	}
	var q struct {
		Zone     string `json:"zone"`
		Speed    string `json:"speed"`
		Grams    int64  `json:"weight_grams"`
		Amount   int64  `json:"amount"`
		Currency string `json:"currency"`
	}
	// An answer about another parcel, in another currency or with an amount
	// that is not 1 to maxQuoteAmount prices nothing.
	if len(raw) > maxResponseBytes || json.Unmarshal(raw, &q) != nil || q.Zone != zone || q.Speed != speed ||
		q.Grams != grams || q.Currency != currency || q.Amount <= 0 || q.Amount > maxQuoteAmount {
		return 0, errors.New("shipping-api returned an unusable quote")
	}
	return q.Amount, nil
}
