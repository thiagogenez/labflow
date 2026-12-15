package order

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

// answer is how the stand-in for shipping-api answers one quote request.
type answer = func(url.Values) (int, string)

// newQuotes returns a client of a stand-in for shipping-api that answers as
// respond says.
func newQuotes(t *testing.T, timeout, openFor time.Duration, respond answer) (*fakeShipping, *ShippingQuotes) {
	t.Helper()
	ship, base := newFakeShipping(t, respond)
	return ship, newShippingQuotes(base, timeout, openFor, slog.New(slog.DiscardHandler))
}

func counted(outcome string) float64 {
	return testutil.ToFloat64(shippingQuotes.WithLabelValues(outcome))
}

// order-api sends each request of the shared examples and accepts each
// response, as shipping-api's own tests answer them (D55).
func TestShippingQuotesFollowTheContractExamples(t *testing.T) {
	b, err := os.ReadFile("../../../../contracts/shipping-quote.json")
	if err != nil {
		t.Fatal(err)
	}
	var contract struct {
		Quotes []struct {
			Request struct {
				Zone  string `json:"zone"`
				Speed string `json:"speed"`
				Grams int64  `json:"weight_grams"`
			} `json:"request"`
			Response json.RawMessage `json:"response"`
		} `json:"quotes"`
	}
	if err := json.Unmarshal(b, &contract); err != nil || len(contract.Quotes) == 0 {
		t.Fatalf("no quotes in the contract examples: %v", err)
	}
	for _, q := range contract.Quotes {
		want := fmt.Sprintf("speed=%s&weight_grams=%d&zone=%s", q.Request.Speed, q.Request.Grams, q.Request.Zone)
		_, quotes := newQuotes(t, time.Second, time.Second, func(got url.Values) (int, string) {
			if got.Encode() != want {
				return rejected(got)
			}
			return http.StatusOK, string(q.Response)
		})
		var amount struct {
			Amount int64 `json:"amount"`
		}
		_ = json.Unmarshal(q.Response, &amount)
		got, err := quotes.Gross(t.Context(), q.Request.Zone, q.Request.Speed, q.Request.Grams)
		if err != nil || got != amount.Amount {
			t.Errorf("%s: got %d, %v; want %d", want, got, err, amount.Amount)
		}
	}
}

// Only a 200 about the parcel that was asked for, in euros and with a usable
// amount, prices an order. Of the other answers only a 400 says order-api
// built a bad request; every other status is shipping-api's failure.
func TestShippingQuoteAnswersThatPriceNothing(t *testing.T) {
	body := func(zone, speed string, grams, amount, currency string) string {
		return fmt.Sprintf(`{"zone":%q,"speed":%q,"weight_grams":%s,"amount":%s,"currency":%q}`, zone, speed, grams, amount, currency)
	}
	tests := []struct {
		name     string
		status   int
		body     string
		rejected bool
	}{
		{"bad request", http.StatusBadRequest, `{"status":400}`, true},
		{"forbidden", http.StatusForbidden, `{"status":403}`, false},
		{"not found", http.StatusNotFound, `{"status":404}`, false},
		{"too many requests", http.StatusTooManyRequests, `{"status":429}`, false},
		{"server error", http.StatusInternalServerError, `{}`, false},
		{"not modified", http.StatusNotModified, ``, false},
		{"not JSON", http.StatusOK, `<html>`, false},
		{"another zone", http.StatusOK, body("EU-1", "standard", "1200", "590", "EUR"), false},
		{"another speed", http.StatusOK, body("DE", "express", "1200", "590", "EUR"), false},
		{"another weight", http.StatusOK, body("DE", "standard", "1201", "590", "EUR"), false},
		{"another currency", http.StatusOK, body("DE", "standard", "1200", "590", "USD"), false},
		{"zero amount", http.StatusOK, body("DE", "standard", "1200", "0", "EUR"), false},
		{"negative amount", http.StatusOK, body("DE", "standard", "1200", "-590", "EUR"), false},
		{"fractional amount", http.StatusOK, body("DE", "standard", "1200", "590.5", "EUR"), false},
		{"oversized answer", http.StatusOK, body("DE", "standard", "1200", "590", "EUR") + strings.Repeat(" ", maxResponseBytes), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, quotes := newQuotes(t, time.Second, time.Second, func(url.Values) (int, string) { return tt.status, tt.body })
			gross, err := quotes.Gross(t.Context(), "DE", SpeedStandard, 1200)
			if err == nil || gross != 0 {
				t.Fatalf("got %d, %v; want an error and no price", gross, err)
			}
			if errors.Is(err, errQuoteRejected) != tt.rejected {
				t.Fatalf("error %v, rejected %v", err, tt.rejected)
			}
		})
	}
}

// No real shipment costs more than EUR 10 million: a quote above that prices
// nothing.
func TestShippingQuoteCeiling(t *testing.T) {
	tests := []struct {
		amount int64
		ok     bool
	}{
		{1_000_000_000, true},
		{1_000_000_001, false},
	}
	for _, tt := range tests {
		_, quotes := newQuotes(t, time.Second, time.Second, quoted(tt.amount))
		gross, err := quotes.Gross(t.Context(), "DE", SpeedStandard, 1200)
		if tt.ok && (err != nil || gross != tt.amount) || !tt.ok && (err == nil || gross != 0) {
			t.Errorf("a quote of %d: got %d, %v; accepted %v", tt.amount, gross, err, tt.ok)
		}
	}
}

// A redirect is a failure, never followed: no other host supplies a price.
func TestShippingQuoteRedirectIsNotFollowed(t *testing.T) {
	elsewhere, target := newFakeShipping(t, quoted(590))
	redirect := httptest.NewServer(http.RedirectHandler(target.String()+"/v1/quotes?zone=DE&speed=standard&weight_grams=1200", http.StatusFound))
	t.Cleanup(redirect.Close)
	base, _ := url.Parse(redirect.URL)
	quotes := newShippingQuotes(base, time.Second, time.Second, slog.New(slog.DiscardHandler))
	gross, err := quotes.Gross(t.Context(), "DE", SpeedStandard, 1200)
	if err == nil || gross != 0 || errors.Is(err, errQuoteRejected) {
		t.Fatalf("got %d, %v; want a failure and no price", gross, err)
	}
	if calls := elsewhere.calls(); len(calls) != 0 {
		t.Fatalf("the redirect was followed: the other host received %v", calls)
	}
}

// A slow shipping-api costs a checkout the timeout, no more, whether it
// sends nothing or stops after its headers; either way it has failed (D55).
func TestShippingQuoteTimesOut(t *testing.T) {
	tests := []struct {
		name        string
		stalledBody bool
	}{
		{"no answer", false},
		{"headers at once, then no body", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			release := make(chan struct{})
			ship, quotes := newQuotes(t, 50*time.Millisecond, time.Second, func(q url.Values) (int, string) { <-release; return unavailable(q) })
			t.Cleanup(func() { close(release) }) // before the server closes: it waits for its handlers
			if tt.stalledBody {
				ship.answer(quoted(590))
				ship.stallBody(release)
			}
			failed, start := counted(quoteFailed), time.Now()
			_, err := quotes.Gross(t.Context(), "DE", SpeedStandard, 1200)
			if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, errCallerGone) {
				t.Fatalf("error %v, want the client's own timeout", err)
			}
			if took := time.Since(start); took > 500*time.Millisecond {
				t.Fatalf("the call took %s with a 50 ms timeout", took)
			}
			if n := len(ship.calls()); n != 1 {
				t.Fatalf("%d requests reached shipping-api, want 1", n)
			}
			if got := counted(quoteFailed) - failed; got != 1 {
				t.Fatalf("the timeout counted %v failed quotes, want 1", got)
			}
		})
	}
}

// Five failures in a row stop the calls; after the pause one trial call
// decides whether they resume (D55). The numbers here are the decision's own,
// so a changed constant fails the test.
func TestBreakerOpensAtTheFifthFailureAndTriesAgain(t *testing.T) {
	const openFor = 100 * time.Millisecond
	ship, quotes := newQuotes(t, time.Second, openFor, unavailable)
	call := func() error {
		_, err := quotes.Gross(t.Context(), "DE", SpeedStandard, 1200)
		return err
	}
	for range 4 {
		if call() == nil {
			t.Fatal("a 503 priced an order")
		}
	}
	// Four failures leave the breaker closed: the fifth call is made.
	if call() == nil {
		t.Fatal("a 503 priced an order")
	}
	if hits := len(ship.calls()); hits != 5 {
		t.Fatalf("%d calls reached shipping-api, want 5: the breaker opened before the fifth failure", hits)
	}
	// The fifth failure opened it: the sixth call and the next ones are not.
	skipped := counted(quoteSkipped)
	for range 3 {
		if call() == nil {
			t.Fatal("an open breaker priced an order")
		}
	}
	if hits := len(ship.calls()); hits != 5 {
		t.Fatalf("%d calls reached shipping-api, want 5: an open breaker does not call", hits)
	}
	if got := counted(quoteSkipped) - skipped; got != 3 {
		t.Fatalf("%v skipped quotes counted, want 3", got)
	}

	// The trial call fails: the breaker opens again at once.
	time.Sleep(openFor + 50*time.Millisecond)
	_, _ = call(), call()
	if hits := len(ship.calls()); hits != 6 {
		t.Fatalf("%d calls reached shipping-api, want 6: one trial after the pause", hits)
	}

	// The next trial succeeds: calls resume.
	ship.answer(quoted(590))
	time.Sleep(openFor + 50*time.Millisecond)
	for range 3 {
		if err := call(); err != nil {
			t.Fatalf("a recovered shipping-api is still not called: %v", err)
		}
	}
	if hits := len(ship.calls()); hits != 9 {
		t.Fatalf("%d calls reached shipping-api, want 9", hits)
	}
}

// Only failures in a row open the breaker. A quote resets the count, and so
// does a rejected request: a 400 proves shipping-api is up and answering.
func TestBreakerCountsOnlyFailuresInARow(t *testing.T) {
	four := slices.Repeat([]answer{unavailable}, 4)
	tests := []struct {
		name    string
		answers []answer
	}{
		{"a quote between two runs of four failures", slices.Concat(four, []answer{quoted(590)}, four)},
		{"a rejected request between four failures and a fifth", slices.Concat(four, []answer{rejected, unavailable})},
		{"ten rejected requests", slices.Repeat([]answer{rejected}, 10)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ship, quotes := newQuotes(t, time.Second, time.Minute, unavailable)
			for _, respond := range tt.answers {
				ship.answer(respond)
				_, _ = quotes.Gross(t.Context(), "DE", SpeedStandard, 1200)
			}
			// One more call shows whether the last answer opened the breaker.
			_, _ = quotes.Gross(t.Context(), "DE", SpeedStandard, 1200)
			if hits, want := len(ship.calls()), len(tt.answers)+1; hits != want {
				t.Fatalf("%d of %d calls reached shipping-api: the breaker opened without five failures in a row", hits, want)
			}
		})
	}
}

// A trial call answered 400 closes the breaker: shipping-api is back. The
// caller still gets the rejection.
func TestBreakerClosesOnARejectedTrialCall(t *testing.T) {
	const openFor = 100 * time.Millisecond
	ship, quotes := newQuotes(t, time.Second, openFor, unavailable)
	for range 5 {
		_, _ = quotes.Gross(t.Context(), "DE", SpeedStandard, 1200)
	}
	ship.answer(rejected)
	time.Sleep(openFor + 50*time.Millisecond)
	if _, err := quotes.Gross(t.Context(), "DE", SpeedStandard, 1200); !errors.Is(err, errQuoteRejected) {
		t.Fatalf("error %v, want the rejected trial call", err)
	}
	// A closed breaker takes five failures to open; a half-open one, a single one.
	ship.answer(unavailable)
	for range 2 {
		_, _ = quotes.Gross(t.Context(), "DE", SpeedStandard, 1200)
	}
	if hits := len(ship.calls()); hits != 8 {
		t.Fatalf("%d calls reached shipping-api, want 8: the rejected trial call did not close the breaker", hits)
	}
}

// A caller that went away, cancelled or past its own deadline, says nothing
// about shipping-api: the breaker stays closed and no failure is counted.
func TestCallersThatWentAwayCountNowhere(t *testing.T) {
	tests := []struct {
		name string
		gone func() (context.Context, context.CancelFunc)
		want error
	}{
		{"cancelled", func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			return ctx, cancel
		}, context.Canceled},
		{"a deadline shorter than the client's timeout", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(t.Context(), 20*time.Millisecond)
		}, context.DeadlineExceeded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			release := make(chan struct{})
			ship, quotes := newQuotes(t, time.Second, time.Minute, func(q url.Values) (int, string) { <-release; return unavailable(q) })
			t.Cleanup(func() { close(release) }) // before the server closes: it waits for its handlers
			failed := counted(quoteFailed)
			for range 10 {
				ctx, cancel := tt.gone()
				_, err := quotes.Gross(ctx, "DE", SpeedStandard, 1200)
				cancel()
				if !errors.Is(err, tt.want) {
					t.Fatalf("error %v, want the caller's %v", err, tt.want)
				}
			}
			if got := counted(quoteFailed) - failed; got != 0 {
				t.Fatalf("%v callers that went away counted as shipping-api failures", got)
			}
			ship.answer(quoted(590))
			if gross, err := quotes.Gross(t.Context(), "DE", SpeedStandard, 1200); err != nil || gross != 590 {
				t.Fatalf("got %d, %v after callers that went away; want 590 from a closed breaker", gross, err)
			}
		})
	}
}

// The alert on the fallback rate computes a ratio over the four outcomes, so
// each series exists, at 0, before its outcome first happens (D44).
func TestShippingQuoteOutcomesStartAtZero(t *testing.T) {
	shippingQuotes.Reset() // the collector is the package's: earlier tests counted
	newQuotes(t, time.Second, time.Second, unavailable)
	if n := testutil.CollectAndCount(shippingQuotes); n != 4 {
		t.Fatalf("%d outcome series before any call, want 4", n)
	}
	for _, outcome := range []string{"quoted", "failed", "rejected", "skipped"} {
		if got := counted(outcome); got != 0 {
			t.Errorf("outcome %s starts at %v, want 0", outcome, got)
		}
	}
	if n := testutil.CollectAndCount(shippingQuotes); n != 4 {
		t.Fatalf("%d outcome series, want only the 4 named", n)
	}
}

// The alert on the fallback rate reads these labels (D44).
func TestShippingQuoteOutcomesAreCounted(t *testing.T) {
	tests := []struct {
		outcome string
		respond answer
	}{
		{quoteQuoted, quoted(590)},
		{quoteFailed, unavailable},
		{quoteRejected, rejected},
	}
	for _, tt := range tests {
		_, quotes := newQuotes(t, time.Second, time.Second, tt.respond)
		before := counted(tt.outcome)
		_, _ = quotes.Gross(t.Context(), "DE", SpeedStandard, 1200)
		if got := counted(tt.outcome) - before; got != 1 {
			t.Errorf("outcome %s counted %v times, want 1", tt.outcome, got)
		}
	}
}
