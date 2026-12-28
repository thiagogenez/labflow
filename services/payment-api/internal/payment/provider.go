package payment

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"time"

	"github.com/thiagogenez/labflow/libs/go/httpclient"
	"github.com/thiagogenez/labflow/libs/go/idempotency"
)

// maxResponseBytes bounds what is read from the provider.
const maxResponseBytes = 64 << 10

// rejectionCodes are the provider's answers to a request it will never accept;
// they end the payment. Any other 400 is an unknown outcome.
var rejectionCodes = map[string]bool{
	"invalid_token": true, "token_already_used": true, "invalid_amount": true,
	"invalid_currency": true, "invalid_metadata": true,
}

// refundRefusals are the provider's answers to a refund request it does not
// accept; a person must look. charge_not_refundable is one of them: the
// refund is requested only after the provider reported the charge as
// succeeded, so this refusal contradicts the provider's own answer.
var refundRefusals = map[string]bool{
	"invalid_amount": true, "invalid_charge": true, "refund_exceeds_charge": true, "charge_not_refundable": true,
}

// Whatever the provider names is bounded before it is stored, logged or
// returned: providerID a charge or refund ID, providerCode a decline or
// failure code. A value outside them makes the answer malformed.
var (
	providerID   = regexp.MustCompile(`^[A-Za-z0-9_]{1,255}$`)
	providerCode = regexp.MustCompile(`^[a-z0-9_]{1,64}$`)
)

// unknownOutcome means the provider's answer does not settle the payment or
// the refund; the reason is a bounded metric label.
type unknownOutcome struct {
	reason string
	err    error
}

func (u *unknownOutcome) Error() string { return u.reason + ": " + u.err.Error() }
func (u *unknownOutcome) Unwrap() error { return u.err }

func unknown(reason string, format string, args ...any) error {
	return &unknownOutcome{reason: reason, err: fmt.Errorf(format, args...)}
}

// providerCharge is the provider's view of a charge, with the status in this
// service's spelling.
type providerCharge struct {
	ID          string            `json:"id"`
	Amount      int64             `json:"amount"`
	Currency    string            `json:"currency"`
	Metadata    map[string]string `json:"metadata"`
	Status      string            `json:"status"`
	FailureCode string            `json:"failure_code"`
	// Rejected marks a request the provider refused as invalid, as opposed
	// to a card decline; both end the payment.
	Rejected bool `json:"-"`
}

// parseCharge reads a charge object. It reports false unless the charge is
// id, or any charge with a bounded ID when id is empty, and has a known
// status, with its bounded code when failed. The provider's "canceled"
// becomes StatusCancelled.
func parseCharge(raw []byte, id string) (providerCharge, bool) {
	var c providerCharge
	if json.Unmarshal(raw, &c) != nil || !providerID.MatchString(c.ID) || (id != "" && c.ID != id) {
		return c, false
	}
	switch c.Status {
	case StatusPending, StatusSucceeded:
	case StatusFailed:
		return c, providerCode.MatchString(c.FailureCode)
	case "canceled":
		c.Status = StatusCancelled
	default:
		return c, false
	}
	// Only a failure has a code: any other charge's is not checked, so not kept.
	c.FailureCode = ""
	return c, true
}

// providerRefund is the provider's view of a refund: pending, succeeded or
// failed.
type providerRefund struct {
	ID          string `json:"id"`
	Charge      string `json:"charge"`
	Amount      int64  `json:"amount"`
	Currency    string `json:"currency"`
	Status      string `json:"status"`
	FailureCode string `json:"failure_code"`
}

// parseRefund reads a refund object. It reports false unless it is r's
// refund, with a bounded ID, of r's charge, amount and currency, and has a
// known status, with a bounded code when failed: an answer about another
// refund settles nothing.
func parseRefund(raw []byte, r Refund) (providerRefund, bool) {
	var pr providerRefund
	if json.Unmarshal(raw, &pr) != nil || !providerID.MatchString(pr.ID) || (r.RefundID != "" && pr.ID != r.RefundID) ||
		pr.Charge != r.ChargeID || pr.Amount != r.Amount || pr.Currency != r.Currency {
		return pr, false
	}
	switch pr.Status {
	case StatusPending, StatusSucceeded:
		return pr, true
	case StatusFailed:
		return pr, providerCode.MatchString(pr.FailureCode)
	}
	return pr, false
}

// Provider calls the card payment provider's API.
type Provider struct {
	base      *url.URL
	secretKey string
	client    *http.Client
}

// NewProvider returns a client whose every call, body included, is bounded by
// timeout. It follows no redirect, so the secret key and the charges go to no
// other host: a redirect stays the 3xx it is, an unknown outcome.
func NewProvider(base *url.URL, secretKey string, timeout time.Duration) *Provider {
	return &Provider{base: base, secretKey: secretKey, client: httpclient.New(timeout)}
}

// Charge asks the provider to charge the payment's token. The order ID is the
// idempotency key, so repeating the call never charges twice: the provider
// returns the original outcome instead, or the charge as it now is, which may
// be cancelled.
func (p *Provider) Charge(ctx context.Context, pay Payment) (providerCharge, error) {
	body, err := json.Marshal(map[string]any{
		"amount": pay.Amount, "currency": pay.Currency, "token": pay.Token,
		"metadata": map[string]string{"order_id": pay.OrderID},
	})
	if err != nil {
		return providerCharge{}, err
	}
	status, resp, err := p.do(ctx, http.MethodPost, "/v1/charges", pay.OrderID, body)
	if err != nil {
		return providerCharge{}, err
	}
	switch status {
	case http.StatusCreated:
		// A declined charge is a 402, never a 201.
		c, ok := parseCharge(resp, "")
		if !ok || c.Status == StatusFailed {
			return providerCharge{}, unknown("malformed", "a created charge without a usable ID or a known status")
		}
		// Before its ID is stored or the payment settled: an answer about
		// another order, amount or currency settles nothing.
		if c.Amount != pay.Amount || c.Currency != pay.Currency || c.Metadata["order_id"] != pay.OrderID {
			return providerCharge{}, unknown("malformed", "a created charge that is not of this order, amount and currency")
		}
		return c, nil
	case http.StatusPaymentRequired, http.StatusBadRequest:
		var problem struct {
			Charge      string `json:"charge"`
			Code        string `json:"code"`
			DeclineCode string `json:"decline_code"`
		}
		// Before code is read: a document that does not decode says nothing.
		if err := json.Unmarshal(resp, &problem); err != nil {
			return providerCharge{}, unknown("malformed", "a %d without a problem body", status)
		}
		if status == http.StatusPaymentRequired {
			if problem.Code != "card_declined" || !providerID.MatchString(problem.Charge) || !providerCode.MatchString(problem.DeclineCode) {
				return providerCharge{}, unknown("malformed", "a 402 that is not a complete card decline")
			}
			return providerCharge{ID: problem.Charge, Status: StatusFailed, FailureCode: problem.DeclineCode}, nil
		}
		// A retry with this payment's key finds its own charge, so a used
		// token here means another order spent it: final for this payment.
		if !rejectionCodes[problem.Code] {
			return providerCharge{}, unknown("malformed", "a 400 with an unknown code")
		}
		return providerCharge{Status: StatusFailed, FailureCode: problem.Code, Rejected: true}, nil
	case http.StatusConflict:
		return providerCharge{}, unknown("busy", "the provider is still processing this charge")
	}
	return providerCharge{}, unknown(statusReason(status), "provider returned %d", status)
}

// Get reads a charge's current state.
func (p *Provider) Get(ctx context.Context, chargeID string) (providerCharge, error) {
	status, resp, err := p.do(ctx, http.MethodGet, "/v1/charges/"+url.PathEscape(chargeID), "", nil)
	if err != nil {
		return providerCharge{}, err
	}
	if status != http.StatusOK {
		return providerCharge{}, unknown(statusReason(status), "provider returned %d", status)
	}
	c, ok := parseCharge(resp, chargeID)
	if !ok {
		return providerCharge{}, unknown("malformed", "a charge that is not %s or has an unknown status", chargeID)
	}
	return c, nil
}

// cancelRefusals maps the provider's reasons for not cancelling a charge to
// the status the charge it sends along must then have.
var cancelRefusals = map[string]string{
	"charge_already_succeeded": StatusSucceeded,
	"charge_already_failed":    StatusFailed,
	"charge_not_cancelable":    StatusPending,
}

// Cancel asks the provider to cancel a charge and returns the charge as the
// provider then holds it: cancelled, or, when it refuses, settled or still
// pending. The call needs no idempotency key: its answer depends only on the
// charge's state, so repeating it is safe.
func (p *Provider) Cancel(ctx context.Context, chargeID string) (providerCharge, error) {
	status, resp, err := p.do(ctx, http.MethodPost, "/v1/charges/"+url.PathEscape(chargeID)+"/cancel", "", nil)
	if err != nil {
		return providerCharge{}, err
	}
	switch status {
	case http.StatusOK:
		if c, ok := parseCharge(resp, chargeID); ok && c.Status == StatusCancelled {
			return c, nil
		}
		return providerCharge{}, unknown("malformed", "a cancellation of another charge, or one that left %s uncancelled", chargeID)
	case http.StatusBadRequest:
		var problem struct {
			Code   string          `json:"code"`
			Charge json.RawMessage `json:"charge"`
		}
		if json.Unmarshal(resp, &problem) != nil {
			return providerCharge{}, unknown("malformed", "a 400 without a problem body")
		}
		if c, ok := parseCharge(problem.Charge, chargeID); ok && c.Status == cancelRefusals[problem.Code] {
			return c, nil
		}
		return providerCharge{}, unknown("malformed", "a refused cancellation whose code and charge disagree")
	}
	return providerCharge{}, unknown(statusReason(status), "provider returned %d", status)
}

// refundKey is the one idempotency key of an order's refund request. It is
// derived from the order ID, so repeating the request never refunds twice,
// and differs from the charge's key, the order ID itself: the provider keeps
// the keys of charges and refunds in one namespace. Every unanswered attempt
// (a timeout, a connection error, a 5xx or a 409) keeps the key, because one
// of them may have created the refund.
func refundKey(r Refund) string { return "refund-" + r.OrderID }

// Refund asks the provider to refund the late charge in full. A refund the
// provider refuses for good comes back failed, with its reason.
func (p *Provider) Refund(ctx context.Context, r Refund) (providerRefund, error) {
	body, _ := json.Marshal(map[string]any{"charge": r.ChargeID, "amount": r.Amount}) // cannot fail: plain data
	status, resp, err := p.do(ctx, http.MethodPost, "/v1/refunds", refundKey(r), body)
	if err != nil {
		return providerRefund{}, err
	}
	switch status {
	case http.StatusCreated:
		if pr, ok := parseRefund(resp, r); ok {
			return pr, nil
		}
		return providerRefund{}, unknown("malformed", "a created refund that is not of this charge and amount or has an unknown status")
	case http.StatusPaymentRequired, http.StatusBadRequest:
		var problem struct {
			Code        string `json:"code"`
			FailureCode string `json:"failure_code"`
			Refund      string `json:"refund"`
		}
		// Before code is read: a document that decodes only in part, such
		// as one whose failure_code is not a string, says nothing.
		if json.Unmarshal(resp, &problem) != nil {
			return providerRefund{}, unknown("malformed", "a %d without a problem body", status)
		}
		switch {
		case status == http.StatusPaymentRequired && problem.Code == "refund_failed" && providerID.MatchString(problem.Refund) && providerCode.MatchString(problem.FailureCode):
			return providerRefund{ID: problem.Refund, Status: StatusFailed, FailureCode: problem.FailureCode}, nil
		case status == http.StatusBadRequest && refundRefusals[problem.Code]:
			return providerRefund{Status: StatusFailed, FailureCode: problem.Code}, nil
		}
		return providerRefund{}, unknown("malformed", "a %d that is not a complete refund refusal", status)
	case http.StatusConflict:
		return providerRefund{}, unknown("busy", "the provider is still processing this refund")
	}
	return providerRefund{}, unknown(statusReason(status), "provider returned %d", status)
}

// GetRefund reads a pending refund's current state.
func (p *Provider) GetRefund(ctx context.Context, r Refund) (providerRefund, error) {
	status, resp, err := p.do(ctx, http.MethodGet, "/v1/refunds/"+url.PathEscape(r.RefundID), "", nil)
	if err != nil {
		return providerRefund{}, err
	}
	if status != http.StatusOK {
		return providerRefund{}, unknown(statusReason(status), "provider returned %d", status)
	}
	pr, ok := parseRefund(resp, r)
	if !ok {
		return providerRefund{}, unknown("malformed", "a refund that is not %s or has an unknown status", r.RefundID)
	}
	return pr, nil
}

func (p *Provider) do(ctx context.Context, method, path, idemKey string, body []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, p.base.JoinPath(path).String(), bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+p.secretKey)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if idemKey != "" {
		req.Header.Set(idempotency.Header, idempotency.Quote(idemKey))
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return 0, nil, transportOutcome(ctx, "call provider", err)
	}
	defer func() { _ = resp.Body.Close() }() // a failed close of a read body loses nothing
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return 0, nil, transportOutcome(ctx, "read provider response", err)
	}
	if len(b) > maxResponseBytes {
		return 0, nil, unknown("malformed", "a response larger than %d bytes", maxResponseBytes)
	}
	return resp.StatusCode, b, nil
}

// transportOutcome tells our own cancellation (a resolver round ending) from a
// provider timeout and from a network failure.
func transportOutcome(ctx context.Context, op string, err error) error {
	var netErr net.Error
	switch {
	case ctx.Err() != nil:
		return unknown("canceled", "%s: %w", op, err)
	case errors.As(err, &netErr) && netErr.Timeout():
		return unknown("timeout", "%s: %w", op, err)
	}
	return unknown("network", "%s: %w", op, err)
}

func statusReason(status int) string {
	switch {
	case status >= http.StatusInternalServerError:
		return "http_5xx"
	case status >= http.StatusBadRequest:
		return "http_4xx"
	}
	return "unexpected_status"
}
