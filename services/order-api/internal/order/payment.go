package order

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/thiagogenez/labflow/libs/go/httpclient"
	"github.com/thiagogenez/labflow/libs/go/idempotency"
)

const (
	// maxResponseBytes bounds what is read from payment-api.
	maxResponseBytes = 64 << 10
	// paymentTimeout bounds one call to payment-api, body included, well
	// inside checkoutTimeout.
	paymentTimeout = 5 * time.Second
)

// Payment outcomes, also the order_checkouts_total labels.
const (
	outcomePaid     = "paid"
	outcomeDeclined = "declined"
	outcomePending  = "pending"
	outcomeUnknown  = "unknown"
	// outcomeMismatch is an answer that is not this order's payment: it
	// settles nothing. Only a read gives it.
	outcomeMismatch = "mismatch"
	// outcomeCancelled is a payment cancelled at payment-api: the order fails.
	outcomeCancelled = "cancelled"
	// outcomeNoRecord is payment-api's 404 to a read: it has no payment for
	// the order, so the charge never reached it.
	outcomeNoRecord = "no_record"
)

var (
	paymentCalls = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "order_payment_api_duration_seconds",
		Help:    "Duration of charge calls to payment-api, by outcome.",
		Buckets: prometheus.DefBuckets,
	}, []string{"outcome"})
	// declineCode bounds what the provider's decline reason may be before it
	// is stored, logged and shown to the customer.
	declineCode = regexp.MustCompile(`^[a-z0-9_]{1,64}$`)
)

// paymentResult is payment-api's answer about an order's charge.
type paymentResult struct {
	Outcome     string
	DeclineCode string
}

// errUnknownOutcome means payment-api's answer does not settle the payment:
// the order stays pending for the reconciler (D51).
var errUnknownOutcome = errors.New("payment outcome unknown")

// Payments calls payment-api.
type Payments struct {
	base   *url.URL
	client *http.Client
}

// NewPayments returns a client whose every call, body included, is bounded
// by paymentTimeout. It follows no redirect, so the payment token and the
// charge go to no other host.
func NewPayments(base *url.URL) *Payments {
	return &Payments{base: base, client: httpclient.New(paymentTimeout)}
}

// Pay charges the order's token for its total. The order ID is the
// idempotency key, so repeating the call never charges twice (D51).
func (p *Payments) Pay(ctx context.Context, o Order) (paymentResult, error) {
	start := time.Now()
	res, err := p.pay(ctx, o)
	outcome := res.Outcome
	if err != nil {
		outcome = outcomeUnknown
	}
	paymentCalls.WithLabelValues(outcome).Observe(time.Since(start).Seconds())
	return res, err
}

// Get reads the order's payment as payment-api holds it now. A repeated
// charge request would get the stored answer of the first instead (D51).
func (p *Payments) Get(ctx context.Context, o Order) (paymentResult, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.base.JoinPath("/v1/payments", o.ID).String(), nil)
	if err != nil {
		return paymentResult{}, err
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return paymentResult{}, fmt.Errorf("%w: %w", errUnknownOutcome, err)
	}
	defer func() { _ = resp.Body.Close() }() // a failed close of a read body loses nothing
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return paymentResult{Outcome: outcomeNoRecord}, nil
	case err != nil || len(raw) > maxResponseBytes || resp.StatusCode != http.StatusOK:
		return paymentResult{}, fmt.Errorf("%w: payment-api answered the read with %d", errUnknownOutcome, resp.StatusCode)
	}
	return parsePayment(o, raw), nil
}

// Cancel asks payment-api to cancel the order's charge and returns the
// payment as the cancellation left it; pending when payment-api answers 202,
// because the provider did not confirm the cancellation yet. For an order it
// has no payment for, payment-api records a cancelled one, which is never
// charged afterwards (D51).
func (p *Payments) Cancel(ctx context.Context, o Order) (paymentResult, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.base.JoinPath("/v1/payments", o.ID, "cancel").String(), nil)
	if err != nil {
		return paymentResult{}, err
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return paymentResult{}, fmt.Errorf("%w: %w", errUnknownOutcome, err)
	}
	defer func() { _ = resp.Body.Close() }() // a failed close of a read body loses nothing
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	switch {
	case err != nil || len(raw) > maxResponseBytes:
		return paymentResult{}, fmt.Errorf("%w: unreadable %d answer to the cancellation", errUnknownOutcome, resp.StatusCode)
	case resp.StatusCode == http.StatusAccepted:
		return paymentResult{Outcome: outcomePending}, nil
	case resp.StatusCode != http.StatusOK:
		return paymentResult{}, fmt.Errorf("%w: payment-api answered the cancellation with %d", errUnknownOutcome, resp.StatusCode)
	}
	return parsePayment(o, raw), nil
}

// parsePayment judges a payment as payment-api renders it against the order:
// only a succeeded payment of the order's ID, amount and currency is paid,
// and anything that is not this order's payment is a mismatch.
func parsePayment(o Order, raw []byte) paymentResult {
	var p struct {
		OrderID     string `json:"order_id"`
		Status      string `json:"status"`
		Amount      int64  `json:"amount"`
		Currency    string `json:"currency"`
		DeclineCode string `json:"decline_code"`
	}
	if json.Unmarshal(raw, &p) != nil || p.OrderID != o.ID {
		return paymentResult{Outcome: outcomeMismatch}
	}
	// A payment that failed or was cancelled is matched on the order alone:
	// one cancelled before any charge was requested has no amount.
	switch p.Status {
	case "succeeded":
		if p.Amount == o.Priced.Totals.Gross && p.Currency == currency {
			return paymentResult{Outcome: outcomePaid}
		}
	case "failed":
		if declineCode.MatchString(p.DeclineCode) {
			return paymentResult{Outcome: outcomeDeclined, DeclineCode: p.DeclineCode}
		}
	case "cancelled":
		return paymentResult{Outcome: outcomeCancelled}
	case "pending":
		return paymentResult{Outcome: outcomePending}
	}
	return paymentResult{Outcome: outcomeMismatch}
}

func (p *Payments) pay(ctx context.Context, o Order) (paymentResult, error) {
	gross := o.Priced.Totals.Gross
	body, _ := json.Marshal(map[string]any{"order_id": o.ID, "token": o.PaymentToken, "amount": gross, "currency": currency}) // cannot fail: plain data
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.base.JoinPath("/v1/payments").String(), bytes.NewReader(body))
	if err != nil {
		return paymentResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(idempotency.Header, idempotency.Quote(o.ID))
	resp, err := p.client.Do(req)
	if err != nil {
		return paymentResult{}, fmt.Errorf("%w: %w", errUnknownOutcome, err)
	}
	defer func() { _ = resp.Body.Close() }() // a failed close of a read body loses nothing
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil || len(raw) > maxResponseBytes {
		return paymentResult{}, fmt.Errorf("%w: unreadable %d response", errUnknownOutcome, resp.StatusCode)
	}
	// An answer about another order or amount settles nothing.
	var answer struct {
		OrderID     string `json:"order_id"`
		Amount      int64  `json:"amount"`
		Currency    string `json:"currency"`
		Status      any    `json:"status"` // a string on a payment, a number on a problem
		Code        string `json:"code"`
		DeclineCode string `json:"decline_code"`
	}
	if json.Unmarshal(raw, &answer) != nil {
		answer.OrderID = ""
	}
	switch {
	case resp.StatusCode == http.StatusCreated && answer.OrderID == o.ID && answer.Amount == gross &&
		answer.Currency == currency && answer.Status == "succeeded":
		return paymentResult{Outcome: outcomePaid}, nil
	case resp.StatusCode == http.StatusPaymentRequired && answer.OrderID == o.ID &&
		answer.Code == "payment_declined" && declineCode.MatchString(answer.DeclineCode):
		return paymentResult{Outcome: outcomeDeclined, DeclineCode: answer.DeclineCode}, nil
	case resp.StatusCode == http.StatusAccepted && answer.OrderID == o.ID && answer.Amount == gross &&
		answer.Currency == currency && answer.Status == "pending":
		return paymentResult{Outcome: outcomePending}, nil
	case resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusUnprocessableEntity:
		// order-api sent a request payment-api refuses, which a retry cannot
		// fix: an error worth alerting on.
		return paymentResult{}, fmt.Errorf("payment-api rejected the payment request with %d", resp.StatusCode)
	}
	// 409 (a concurrent call with this key), 5xx, a redirect, and a 201, 202
	// or 402 that does not match the order leave the charge unknown.
	return paymentResult{}, fmt.Errorf("%w: payment-api returned %d", errUnknownOutcome, resp.StatusCode)
}
