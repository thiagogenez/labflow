package order

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

// newPayments returns a client of a stand-in for payment-api served by h.
func newPayments(t *testing.T, h http.Handler) *Payments {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	base, _ := url.Parse(srv.URL)
	return NewPayments(base)
}

// charged is an order as checkout hands it to the payment client.
func charged() Order {
	o := Order{ID: "0190aa52-7a3c-7e41-9d6b-5d2c3a1b9f00", PaymentToken: "tok_test"}
	o.Priced.Totals.Gross = 13240
	return o
}

// A redirect leaves the charge unknown and is never followed: the payment
// token goes to no other host, and no other host says an order is paid.
func TestPaymentRedirectIsNotFollowed(t *testing.T) {
	elsewhere := &fakePayments{respond: paid}
	other := httptest.NewServer(elsewhere)
	t.Cleanup(other.Close)
	payments := newPayments(t, http.RedirectHandler(other.URL+"/v1/payments", http.StatusTemporaryRedirect))
	res, err := payments.Pay(t.Context(), charged())
	if !errors.Is(err, errUnknownOutcome) || res.Outcome != "" {
		t.Fatalf("got %+v, %v; want an unknown outcome", res, err)
	}
	if calls := elsewhere.calls(); len(calls) != 0 {
		t.Fatalf("the redirect was followed: the other host received %+v", calls)
	}
}
