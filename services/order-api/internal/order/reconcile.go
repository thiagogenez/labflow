package order

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/thiagogenez/labflow/libs/go/outbox"
)

const (
	// A pending order's payment is first read reconcileFirstWait after the
	// order was created, then after twice the previous wait each time, at
	// most reconcileMaxWait apart (D51).
	reconcileFirstWait = 15 * time.Second
	reconcileMaxWait   = time.Minute
	// reconcileWorkers reconcile orders in parallel; each claims one at a
	// time. They are the brake as well: while payment-api hangs, 4 workers
	// waiting 5 seconds each get through 48 orders a minute, so reads and
	// cancellations run late by the backlog, which the oldest-age gauge
	// shows, and payment-api meets no burst when it comes back.
	reconcileWorkers = 4
	// reconcileMinLease is the shortest lease worth working under. A claim
	// that lands closer than this to the give-up time does nothing: the next
	// one, at the give-up time, asks for the cancellation.
	reconcileMinLease = 100 * time.Millisecond
	// reconcileTimeout bounds one reconciliation, from its claim on: two
	// calls to payment-api and the writes. A lease shorter than this, as the
	// last one before the give-up time can be, bounds it instead.
	reconcileTimeout = 15 * time.Second
)

var (
	tracer = otel.Tracer("github.com/thiagogenez/labflow/services/order-api/internal/order")
	// reconciliations counts what each reconciliation found, not status
	// changes: an order another settler wrote first still counts as found.
	reconciliations = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "order_payment_reconciliations_total",
		Help: "Reconciliations of pending orders, by what was found: paid, failed, pending, mismatch (an answer that is not the order's payment) or unknown (payment-api gave no usable answer, or the outcome could not be recorded).",
	}, []string{"outcome"})
)

// RunReconciler reconciles the pending orders due every interval until ctx
// ends. Then it starts nothing more and returns once the reconciliations in
// progress have ended, reconcileTimeout later at most. Several replicas may
// run it: each claims different orders.
func (s *Service) RunReconciler(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			// A tick is ready together with ctx.Done, and select picks either.
			if ctx.Err() != nil {
				return
			}
			s.Reconcile(ctx)
		}
	}
}

// Reconcile takes every pending order due for it one step further, with
// several workers that each claim one order at a time, until none is left or
// ctx ends, and returns how many it worked on.
func (s *Service) Reconcile(ctx context.Context) int {
	var worked atomic.Int64
	var wg sync.WaitGroup
	for range reconcileWorkers {
		wg.Go(func() {
			for ctx.Err() == nil && s.reconcileNext(ctx) {
				worked.Add(1)
			}
		})
	}
	wg.Wait()
	return int(worked.Load())
}

// reconcileNext claims the order most overdue and reconciles it, and reports
// whether there was one. The claim is given up when ctx ends, so a worker
// still waiting for a database connection at shutdown takes no new order.
// Once an order is claimed its work goes on when ctx ends, so a shutdown
// cuts no call short, and all of it, the loading of the order included, ends
// with the claim's lease or reconcileTimeout after the claim began,
// whichever comes first: when the lease ends another replica may claim the
// order, and before the give-up time the lease never passes it, so no call
// made for a read is still being sent after it.
func (s *Service) reconcileNext(ctx context.Context) bool {
	started := time.Now()
	claiming, cancel := context.WithDeadline(ctx, started.Add(reconcileTimeout))
	id, lease, claimed, err := s.store.ClaimDue(claiming, s.now(), s.giveUpAfter)
	cancel()
	if !claimed {
		if err != nil && ctx.Err() == nil {
			s.log.WarnContext(ctx, "claim of a pending order failed", "error", err)
		}
		return false
	}
	if lease < reconcileMinLease {
		reconciliations.WithLabelValues(outcomePending).Inc()
		return true
	}
	work, cancel := context.WithDeadline(context.WithoutCancel(ctx), started.Add(min(lease, reconcileTimeout)))
	defer cancel()
	o, err := s.store.Get(work, id)
	if err != nil {
		// Claimed, and its next reconciliation scheduled, but not loaded.
		reconciliations.WithLabelValues(outcomeUnknown).Inc()
		s.log.WarnContext(ctx, "order not reconciled; it stays pending", "order_id", id, "error", err)
		return true
	}
	s.reconcile(work, o)
	return true
}

// reconcile reads the order's payment and settles the order if the payment
// is settled; its claim has already scheduled the next reconciliation. It
// runs as a child of the checkout that created the order, so the event of an
// order settled here continues that trace (D61).
func (s *Service) reconcile(ctx context.Context, o Order) {
	ctx, span := tracer.Start(propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": o.TraceParent}),
		"reconcile order payment", trace.WithAttributes(attribute.String("labflow.order_id", o.ID)))
	defer span.End()
	outcome, err := s.settle(ctx, o)
	if err != nil {
		outcome = outcomeUnknown
		s.log.WarnContext(ctx, "order not reconciled; it stays pending", "order_id", o.ID, "error", err)
	}
	reconciliations.WithLabelValues(outcome).Inc()
}

// settle reads the order's payment, records what it settles, and returns
// what it found.
func (s *Service) settle(ctx context.Context, o Order) (string, error) {
	var res paymentResult
	var err error
	if s.givenUp(o) {
		// The payment never settled: have it cancelled and follow the answer,
		// which may still be a charge that succeeded (D51).
		res, err = s.payments.Cancel(ctx, o)
	} else if res, err = s.payments.Get(ctx, o); err == nil && res.Outcome == outcomeNoRecord {
		// The checkout's charge never reached payment-api: send it again,
		// under the order's key, unless the give-up time came meanwhile;
		// then the next reconciliation cancels. Nothing else allows a charge
		// from here.
		if s.givenUp(o) {
			return outcomePending, nil
		}
		s.log.InfoContext(ctx, "payment-api has no payment for the order; sending the charge again", "order_id", o.ID)
		res, err = s.payments.Pay(ctx, o)
	}
	if err != nil {
		return "", err
	}
	switch res.Outcome {
	case outcomePaid:
		return outcomePaid, s.markPaid(ctx, o)
	case outcomeDeclined:
		return outcomeFailed, s.fail(ctx, o, res.DeclineCode, reasonDeclined)
	case outcomeCancelled:
		return outcomeFailed, s.fail(ctx, o, "", reasonTimedOut)
	case outcomeMismatch:
		s.log.ErrorContext(ctx, "payment-api answered a payment that is not the order's; the order stays pending", "order_id", o.ID)
	}
	return res.Outcome, nil
}

// givenUp reports whether the order is at or past its give-up time.
func (s *Service) givenUp(o Order) bool {
	return !s.now().Before(o.CreatedAt.Add(s.giveUpAfter))
}

// outcomeFailed is the reconciliation counter's label for an order found
// failed: its payment was declined or cancelled.
const outcomeFailed = "failed"

// fail records that the order's payment failed and writes the event that has
// the customer told, who left the checkout without an answer.
func (s *Service) fail(ctx context.Context, o Order, declineCode, reason string) error {
	eventID, payload, err := failedEvent(ctx, o, reason)
	if err != nil {
		return err
	}
	changed, err := s.store.MarkFailed(ctx, o.ID, declineCode,
		&outbox.Event{ID: eventID, Topic: outboxTopic, AggregateID: o.ID, Type: TypeOrderPaymentFailed, Payload: payload})
	if changed {
		s.log.InfoContext(ctx, "order payment failed", "order_id", o.ID, "reason", reason, "event_id", eventID)
	}
	return err
}
