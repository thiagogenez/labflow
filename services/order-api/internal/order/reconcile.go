package order

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	// A pending order's payment is first read reconcileFirstWait after the
	// order was created, then after twice the previous wait each time, at
	// most reconcileMaxWait apart (D51).
	reconcileFirstWait = 15 * time.Second
	reconcileMaxWait   = time.Minute
	// reconcileWorkers reconcile orders in parallel; each claims one at a time.
	reconcileWorkers = 4
	// reconcileTimeout bounds one reconciliation: two calls to payment-api
	// and the writes. It ends before the shortest lease a claim gives.
	reconcileTimeout = 15 * time.Second
)

var tracer = otel.Tracer("github.com/thiagogenez/labflow/services/order-api/internal/order")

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
			for ctx.Err() == nil {
				o, ok, err := s.store.ClaimDue(ctx, s.now())
				if err != nil && ctx.Err() == nil {
					s.log.WarnContext(ctx, "claim of a pending order failed", "error", err)
				}
				if err != nil || !ok {
					return
				}
				worked.Add(1)
				s.reconcile(ctx, o)
			}
		})
	}
	wg.Wait()
	return int(worked.Load())
}

// reconcile reads the order's payment and settles the order if the payment
// is settled; its claim has already scheduled the next reconciliation. It
// goes on when ctx ends, so a shutdown cuts no call short, and runs as a
// child of the checkout that created the order, so the event of an order
// settled here continues that trace (D61).
func (s *Service) reconcile(ctx context.Context, o Order) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reconcileTimeout)
	defer cancel()
	ctx, span := tracer.Start(propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": o.TraceParent}),
		"reconcile order payment", trace.WithAttributes(attribute.String("labflow.order_id", o.ID)))
	defer span.End()
	res, err := s.payments.Get(ctx, o)
	if err != nil {
		s.log.WarnContext(ctx, "payment not read; the order stays pending", "order_id", o.ID, "error", err)
		return
	}
	if res.Outcome != outcomePaid {
		return
	}
	eventID, payload, err := placedEvent(ctx, o)
	if err != nil {
		s.log.ErrorContext(ctx, "reconcile order failed", "order_id", o.ID, "error", err)
		return
	}
	changed, err := s.store.MarkPaid(ctx, o.ID, eventID, payload)
	switch {
	case err != nil:
		s.log.ErrorContext(ctx, "record paid order failed", "order_id", o.ID, "error", err)
	case changed:
		s.log.InfoContext(ctx, "order paid", "order_id", o.ID, "event_id", eventID)
	}
}
