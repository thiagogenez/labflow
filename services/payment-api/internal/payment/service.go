// Package payment charges orders through the card payment provider and keeps
// each order's payment state. It also cancels a charge on request, and
// refunds a charge the provider reports as succeeded after confirming its
// cancellation.
package payment

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	// resolveWorkers settle pending payments in parallel; each claims one at a time.
	resolveWorkers = 4
	// A cancelled payment's charge is read again lateCheckFirst after the
	// cancellation, then after twice as long each time, at most lateCheckMax
	// apart, until a read at or after lateCheckWindow finds it still not
	// paid (D51). While that last read gets no conclusive answer it is
	// repeated every lateCheckMax, until lateCheckGiveUp after the
	// cancellation: then the watch is abandoned, counted and logged.
	lateCheckFirst  = time.Minute
	lateCheckMax    = time.Hour
	lateCheckWindow = 24 * time.Hour
	lateCheckGiveUp = 48 * time.Hour
	// A refund request the provider leaves unanswered is repeated every
	// refundRetry, refundAttempts times in all; a pending refund is read
	// every refundPoll until it settles, or until refundPendingLimit after
	// the refund was first requested, when a person takes over (D51).
	refundRetry        = 10 * time.Minute
	refundAttempts     = 3
	refundPoll         = time.Minute
	refundPendingLimit = 5 * 24 * time.Hour
)

// Who confirmed a refund, stored as late_charge_refunds.confirmed_by: the
// provider's answer, or the person who ran confirm-refund.
const (
	confirmedByProvider = "provider"
	confirmedByOperator = "operator"
)

// Outcomes of a read of a cancelled payment's charge, the
// payment_cancelled_charge_reads_total labels.
const (
	readStillCancelled = "still_cancelled"
	readLateSuccess    = "late_success"
	readFailed         = "failed"
)

var (
	settled = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "payments_settled_total",
		Help: "Payments that reached a final status, by status.",
	}, []string{"status"})
	rejections = promauto.NewCounter(prometheus.CounterOpts{
		Name: "payment_provider_rejections_total",
		Help: "Payments failed because the provider rejected the request itself, not the card: an integration fault.",
	})
	unknownOutcomes = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "payment_provider_unknown_outcomes_total",
		Help: "Provider calls whose outcome is unknown, by reason; the payment stays pending, and a refund is tried again.",
	}, []string{"reason"})
	cancellations = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "payment_cancellations_total",
		Help: "Cancellations requested, by result: cancelled at the provider, no_payment (recorded for an order without a payment, which is then never charged), already_cancelled, succeeded or failed (the charge had settled), or pending (the provider did not confirm it now, or the resolver has not learnt the charge yet; the caller asks again).",
	}, []string{"result"})
	lateCharges = promauto.NewCounter(prometheus.CounterOpts{
		Name: "payment_late_charges_total",
		Help: "Charges the provider reported as succeeded after confirming their cancellation; each one is refunded.",
	})
	lateCheckReads = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "payment_cancelled_charge_reads_total",
		Help: "Reads of cancelled payments' charges, by outcome: still_cancelled, late_success (the provider charged it after all; it is refunded) or failed (no conclusive answer; the read is repeated).",
	}, []string{"outcome"})
	lateChecksAbandoned = promauto.NewCounter(prometheus.CounterOpts{
		Name: "payment_cancelled_charge_watches_abandoned_total",
		Help: "Cancelled payments no longer watched although their last read never got a conclusive answer, from 24 to 48 hours after the cancellation: whether the provider charged them is unknown.",
	})
	lateChargeRefunds = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "payment_late_charge_refunds_total",
		Help: "Refunds of late charges, by outcome: confirmed (by the provider; one a person confirms with confirm-refund is recorded in late_charge_refunds.confirmed_by, and counted only in that command's own process), pending at the provider, or needs_attention (a person must look: the provider refused it, or left it unanswered three times or pending for more than 5 days and may have refunded it all the same).",
	}, []string{"outcome"})
	refundsNeedingAttention = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "payment_late_charge_refunds_needing_attention",
		Help: "Refunds of late charges a person must look at: a customer was charged for a cancelled payment, and the provider refused the refund or never said whether it refunded.",
	})
	oldestUnsettledRefund = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "payment_late_charge_refunds_oldest_unsettled_age_seconds",
		Help: "Age of the oldest refund of a late charge the provider has neither confirmed nor refused, measured by the resolver.",
	})
	oldestPending = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "payments_pending_oldest_age_seconds",
		Help: "Age of the oldest pending payment, measured by the resolver.",
	})
	tracer = otel.Tracer("github.com/thiagogenez/labflow/services/payment-api/internal/payment")
)

// errConflict means the order already has a payment with different details.
var errConflict = errors.New("the order already has a different payment")

// Service charges and cancels payments, settles the ones left pending and
// refunds late charges.
type Service struct {
	store    *Store
	provider *Provider
	log      *slog.Logger
	// now is the clock of cancellations, late-charge reads and refunds;
	// tests move it instead of waiting.
	now func() time.Time
}

// NewService wires the store and the provider client.
func NewService(store *Store, provider *Provider, log *slog.Logger) *Service {
	// Every outcome is exported as 0 before it first happens, so the share
	// of failed reads can be computed from the first one.
	for _, outcome := range []string{readStillCancelled, readLateSuccess, readFailed} {
		lateCheckReads.WithLabelValues(outcome)
	}
	return &Service{store: store, provider: provider, log: log, now: time.Now}
}

// Pay records the payment, then charges it. A payment the order already has
// is returned as it is, or charged again if still pending: the provider's
// idempotency key makes that safe.
func (s *Service) Pay(ctx context.Context, p Payment) (Payment, error) {
	stored, created, err := s.store.Create(ctx, p)
	if err != nil {
		return Payment{}, err
	}
	switch {
	case stored.Status == StatusCancelled:
		// A recorded cancellation is never charged, whatever the request
		// says; one recorded before any payment has no details to compare.
		return stored, nil
	case !created && (stored.Amount != p.Amount || stored.Currency != p.Currency || stored.Token != p.Token):
		return Payment{}, errConflict
	case stored.Status != StatusPending:
		return stored, nil
	}
	return s.attempt(ctx, stored)
}

// Cancel cancels the order's payment and returns it as it then is:
// cancelled; succeeded or failed when its charge had settled, which nothing
// changes; or still pending when the provider did not confirm the
// cancellation now, or the provider's charge is not known yet, and the
// caller asks again later. An order without a payment gets a cancelled one,
// with no call to the provider, so a charge request arriving later is never
// charged. Repeating the call is safe: it answers from the payment's record.
func (s *Service) Cancel(ctx context.Context, orderID string) (Payment, error) {
	p, created, err := s.store.CreateCancelled(ctx, orderID, s.now())
	if err != nil {
		return Payment{}, err
	}
	result := "no_payment"
	switch {
	case created:
	case p.Status == StatusCancelled:
		result = "already_cancelled"
	default:
		if p, err = s.cancel(ctx, p); err != nil {
			return Payment{}, err
		}
		result = p.Status
	}
	cancellations.WithLabelValues(result).Inc()
	s.log.InfoContext(ctx, "payment cancellation requested", "order_id", orderID, "result", result)
	return p, nil
}

// cancel asks the provider to cancel a pending payment's charge and records
// its answer; a settled payment is returned as it is.
func (s *Service) cancel(ctx context.Context, p Payment) (Payment, error) {
	// Without a charge ID, the outcome of the charge request was never
	// learnt, and only repeating that request would tell. It may charge the
	// customer, so a cancellation never sends it: the resolver does, and a
	// later cancellation finds the charge ID.
	if p.Status != StatusPending || p.ChargeID == "" {
		return p, nil
	}
	c, err := s.provider.Cancel(ctx, p.ChargeID)
	return s.settle(ctx, p, c, err)
}

// Get returns the order's payment.
func (s *Service) Get(ctx context.Context, orderID string) (Payment, error) {
	return s.store.Get(ctx, orderID)
}

// attempt asks the provider about a pending payment: it reads the charge when
// the provider has already assigned one, and repeats the idempotent charge
// otherwise. An unknown outcome leaves the payment pending.
func (s *Service) attempt(ctx context.Context, p Payment) (Payment, error) {
	var (
		c   providerCharge
		err error
	)
	if p.ChargeID != "" {
		c, err = s.provider.Get(ctx, p.ChargeID)
	} else {
		c, err = s.provider.Charge(ctx, p)
	}
	return s.settle(ctx, p, c, err)
}

// settle records the provider's answer about a pending payment's charge. An
// unknown outcome, or a charge still pending, leaves the payment as it is.
func (s *Service) settle(ctx context.Context, p Payment, c providerCharge, err error) (Payment, error) {
	var u *unknownOutcome
	if errors.As(err, &u) {
		unknownOutcomes.WithLabelValues(u.reason).Inc()
		s.log.WarnContext(ctx, "payment outcome unknown; it stays pending",
			"order_id", p.OrderID, "attempts", p.Attempts, "reason", u.reason, "error", u.err)
		return p, nil
	}
	if err != nil {
		return Payment{}, err
	}
	if c.Status == StatusPending && c.ID == p.ChargeID {
		return p, nil
	}
	updated, changed, err := s.store.Record(ctx, p.OrderID, c, traceparent(ctx), s.now())
	if err != nil {
		return Payment{}, err
	}
	if changed && updated.Status != StatusPending {
		settled.WithLabelValues(updated.Status).Inc()
		if c.Rejected {
			rejections.Inc()
		}
		s.log.InfoContext(ctx, "payment settled", "order_id", p.OrderID, "status", updated.Status,
			"decline_code", updated.DeclineCode, "attempts", p.Attempts)
	}
	return updated, nil
}

// ResolvePending settles the pending payments untouched for lease, with
// several workers that each claim one payment at a time, until none is left
// or ctx ends. It returns how many it tried.
func (s *Service) ResolvePending(ctx context.Context, lease time.Duration) int {
	var tried atomic.Int64
	var wg sync.WaitGroup
	for range resolveWorkers {
		wg.Go(func() {
			tried.Add(int64(drain(ctx, s.log, "pending payment", func() (Payment, bool, error) {
				return s.store.ClaimNext(ctx, lease)
			}, func(p Payment) { s.resolve(ctx, p) })))
		})
	}
	wg.Wait()
	return int(tried.Load())
}

func (s *Service) resolve(ctx context.Context, p Payment) {
	ctx, span := tracer.Start(ctx, "resolve payment")
	defer span.End()
	span.SetAttributes(attribute.String("labflow.order_id", p.OrderID), attribute.Int("labflow.attempts", p.Attempts))
	if _, err := s.attempt(ctx, p); err != nil {
		s.log.ErrorContext(ctx, "resolve payment failed", "order_id", p.OrderID, "error", err)
	}
}

// drain claims and works one item of the named work at a time until none is
// due or ctx ends, and returns how many it worked.
func drain[T any](ctx context.Context, log *slog.Logger, what string, claim func() (T, bool, error), work func(T)) int {
	n := 0
	for ctx.Err() == nil {
		item, ok, err := claim()
		if err != nil && ctx.Err() == nil {
			log.WarnContext(ctx, "claim failed", "work", what, "error", err)
		}
		if err != nil || !ok {
			break
		}
		n++
		work(item)
	}
	return n
}

// WatchCancelled reads the charge of every cancelled payment due for it,
// until none is left or ctx ends, and starts the refund of a charge that
// succeeded after all. It returns how many charges it read.
func (s *Service) WatchCancelled(ctx context.Context) int {
	return drain(ctx, s.log, "cancelled payment's charge", func() (Payment, bool, error) {
		return s.store.ClaimLateCheck(ctx, s.now())
	}, func(p Payment) { s.checkLate(ctx, p) })
}

// checkLate reads a cancelled payment's charge; the claim has already
// scheduled the next read. Only a conclusive answer ends the watch: the
// charge is paid after all, which starts its refund, or it is still not paid
// lateCheckWindow after the cancellation. Anything else leaves the next read
// due, until lateCheckGiveUp.
func (s *Service) checkLate(ctx context.Context, p Payment) {
	ctx, span := tracer.Start(ctx, "check cancelled payment")
	defer span.End()
	span.SetAttributes(attribute.String("labflow.order_id", p.OrderID))
	// The time before the read: an answer says how the charge stood when the
	// provider read it, at the earliest then, so one asked for before
	// lateCheckWindow never counts as the last read, however late it arrives.
	now := s.now()
	c, err := s.provider.Get(ctx, p.ChargeID)
	var u *unknownOutcome
	switch {
	case errors.As(err, &u):
		unknownOutcomes.WithLabelValues(u.reason).Inc()
		s.log.WarnContext(ctx, "cancelled payment's charge not read", "order_id", p.OrderID, "reason", u.reason, "error", u.err)
	case err != nil:
		s.log.ErrorContext(ctx, "check cancelled payment failed", "order_id", p.OrderID, "error", err)
	case c.Status == StatusSucceeded:
		lateCheckReads.WithLabelValues(readLateSuccess).Inc()
		// If this fails, the watch goes on and the charge is read again.
		started, err := s.store.StartRefund(ctx, p.OrderID, now)
		switch {
		case err != nil:
			s.log.ErrorContext(ctx, "record late charge failed", "order_id", p.OrderID, "error", err)
		case started:
			lateCharges.Inc()
			s.log.WarnContext(ctx, "the provider charged a cancelled payment; refunding it", "order_id", p.OrderID)
		}
		return
	case c.Status == StatusCancelled || c.Status == StatusFailed:
		lateCheckReads.WithLabelValues(readStillCancelled).Inc()
		if _, err := s.store.EndWatch(ctx, p.OrderID, now, lateCheckWindow); err != nil {
			s.log.ErrorContext(ctx, "end watch of cancelled payment failed", "order_id", p.OrderID, "error", err)
		}
		return
	}
	if ctx.Err() != nil {
		return // cut short by the round's end, not unanswered: the next read is due
	}
	// No answer, or a charge the provider holds as pending: nothing is known.
	lateCheckReads.WithLabelValues(readFailed).Inc()
	abandoned, err := s.store.EndWatch(ctx, p.OrderID, now, lateCheckGiveUp)
	switch {
	case err != nil:
		s.log.ErrorContext(ctx, "end watch of cancelled payment failed", "order_id", p.OrderID, "error", err)
	case abandoned:
		lateChecksAbandoned.Inc()
		s.log.ErrorContext(ctx, "cancelled payment's charge could not be read since its last read was due; it is no longer watched, and a person must read the charge at the provider; if it was charged, or may still be, run payment-api watch-charge with the order ID",
			"order_id", p.OrderID, "charge_id", p.ChargeID)
	}
}

// RefundLateCharges takes every refund due for it one step further, until
// none is left or ctx ends. It returns how many it worked on. It takes no
// refund without room for a call to the provider to time out before ctx
// does: a call that ctx cuts short is not counted as unanswered, and its
// claim would still put the next one off by refundRetry.
func (s *Service) RefundLateCharges(ctx context.Context) int {
	return drain(ctx, s.log, "refund of a late charge", func() (Refund, bool, error) {
		if end, ok := ctx.Deadline(); ok && time.Until(end) < s.provider.client.Timeout {
			return Refund{}, false, nil
		}
		return s.store.ClaimRefund(ctx, s.now())
	}, func(r Refund) { s.refund(ctx, r) })
}

// refundSpan starts a span that is a child of the request that cancelled the
// payment, so one trace links the cancellation, the refund and whoever
// consumes its event (D61).
func refundSpan(ctx context.Context, r Refund, name string) (context.Context, trace.Span) {
	ctx, span := tracer.Start(propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": r.TraceParent}), name)
	span.SetAttributes(attribute.String("labflow.order_id", r.OrderID))
	return ctx, span
}

// refund asks the provider to refund a late charge, or reads a refund it
// left pending, and records the answer. The provider confirming the refund
// writes the event. A refusal, the last unanswered request, or a refund
// still pending after refundPendingLimit hands the refund to a person and
// writes none.
func (s *Service) refund(ctx context.Context, r Refund) {
	ctx, span := refundSpan(ctx, r, "refund late charge")
	defer span.End()
	var (
		pr  providerRefund
		err error
	)
	wasPending := r.Status == RefundPending
	if wasPending {
		pr, err = s.provider.GetRefund(ctx, r)
	} else {
		pr, err = s.provider.Refund(ctx, r)
	}
	now := s.now()
	var u *unknownOutcome
	switch {
	case errors.As(err, &u):
		unknownOutcomes.WithLabelValues(u.reason).Inc()
		s.log.WarnContext(ctx, "refund of a late charge unanswered", "order_id", r.OrderID, "status", r.Status,
			"unanswered_before", r.Attempts, "reason", u.reason, "error", u.err)
		// A call the end of our own round cut short says nothing about the provider.
		if ctx.Err() != nil {
			return
		}
		if !wasPending {
			r.Attempts++
			if r.Attempts >= refundAttempts {
				r.Status = RefundNeedsAttention
			}
		}
	case err != nil:
		s.log.ErrorContext(ctx, "refund of a late charge failed", "order_id", r.OrderID, "error", err)
		return
	case pr.Status == StatusSucceeded:
		r.RefundID = pr.ID
		eventID, changed, err := s.confirm(ctx, r, confirmedByProvider)
		switch {
		case err != nil:
			// The refund stays due: the provider answers the same key the same way.
			s.log.ErrorContext(ctx, "record confirmed refund of a late charge failed", "order_id", r.OrderID, "error", err)
		case changed:
			s.log.InfoContext(ctx, "late charge refunded", "order_id", r.OrderID, "event_id", eventID)
		}
		return
	case pr.Status == StatusPending:
		r.Status, r.RefundID = RefundPending, pr.ID
	default: // failed: the provider refused
		r.Status, r.RefundID, r.FailureCode = RefundNeedsAttention, pr.ID, pr.FailureCode
	}
	if wasPending && r.Status == RefundPending {
		// Still pending, or not read: its claim scheduled the next read.
		if now.Sub(r.CreatedAt) <= refundPendingLimit {
			return
		}
		r.Status = RefundNeedsAttention
	}
	saved, err := s.store.SaveRefund(ctx, r, now)
	switch {
	case err != nil:
		s.log.ErrorContext(ctx, "record refund of a late charge failed", "order_id", r.OrderID, "error", err)
	case !saved || r.Status == RefundRequested:
	case r.Status == RefundNeedsAttention:
		lateChargeRefunds.WithLabelValues(r.Status).Inc()
		s.callForAPerson(ctx, r)
	default:
		lateChargeRefunds.WithLabelValues(r.Status).Inc()
		s.log.InfoContext(ctx, "refund of a late charge pending at the provider", "order_id", r.OrderID)
	}
}

// callForAPerson logs why a refund needs a person and what to check first.
// Only a refusal means the customer is not refunded: after unanswered
// requests or a refund left pending, the provider may have refunded, and
// refunding by other means without checking could pay the customer twice.
func (s *Service) callForAPerson(ctx context.Context, r Refund) {
	const then = "; once the customer has the money back, run payment-api confirm-refund with the order ID"
	switch {
	case r.FailureCode != "":
		s.log.ErrorContext(ctx, "refund of a late charge needs a person: the provider refused this refund, so the customer is charged and not refunded unless the provider holds an earlier refund of the charge; read the charge's refunds at the provider"+then,
			"order_id", r.OrderID, "charge_id", r.ChargeID, "failure_code", r.FailureCode)
	case r.RefundID != "":
		s.log.ErrorContext(ctx, "refund of a late charge needs a person: the provider has left it pending for more than 5 days, so whether the customer is refunded is unknown; read the refund at the provider before refunding by other means"+then,
			"order_id", r.OrderID, "charge_id", r.ChargeID, "refund_id", r.RefundID)
	default:
		s.log.ErrorContext(ctx, "refund of a late charge needs a person: the provider left every request unanswered, so whether the customer is refunded is unknown; look for a refund under the idempotency key at the provider before refunding by other means"+then,
			"order_id", r.OrderID, "charge_id", r.ChargeID, "idempotency_key", refundKey(r), "unanswered", r.Attempts)
	}
}

// confirm records that the customer has a late charge back, with its event,
// and reports whether this call did: false when the refund is no longer as r
// holds it. by is stored with the refund: confirmedByProvider or
// confirmedByOperator.
func (s *Service) confirm(ctx context.Context, r Refund, by string) (eventID string, changed bool, err error) {
	now := s.now()
	e, err := refundedEvent(ctx, r, now)
	if err != nil {
		return "", false, err
	}
	changed, err = s.store.ConfirmRefund(ctx, r, by, now, e)
	if changed {
		lateChargeRefunds.WithLabelValues(RefundConfirmed).Inc()
	}
	return e.ID, changed, err
}

// ConfirmRefundByHand records that the customer of the order has the money
// of a late charge back, although the provider did not say so: a person
// refunded it by other means, or saw at the provider that the refund did
// happen. It moves a refund that needs attention, or is pending, to
// confirmed and writes its event, as for a refund the provider confirmed.
// It returns one line saying what it did; for a refund already confirmed,
// that it did nothing.
func (s *Service) ConfirmRefundByHand(ctx context.Context, orderID string) (string, error) {
	if !orderUUID(orderID) {
		return "", fmt.Errorf("%q is not an order ID: it must be a lower-case hyphenated UUIDv7", orderID)
	}
	r, err := s.store.Refund(ctx, orderID)
	switch {
	case errors.Is(err, errNotFound):
		return "", fmt.Errorf("order %s has no refund of a late charge", orderID)
	case err != nil:
		return "", err
	case r.Status == RefundConfirmed:
		return fmt.Sprintf("the refund of order %s was already confirmed: nothing done", orderID), nil
	case r.Status == RefundRequested:
		return "", fmt.Errorf("the refund of order %s is still being requested from the provider: wait until it is pending, confirmed or needs_attention", orderID)
	}
	ctx, span := refundSpan(ctx, r, "confirm refund by hand")
	defer span.End()
	eventID, changed, err := s.confirm(ctx, r, confirmedByOperator)
	switch {
	case err != nil:
		return "", err
	case !changed:
		return "", fmt.Errorf("the refund of order %s changed while it was being confirmed: run the command again", orderID)
	}
	s.log.InfoContext(ctx, "late charge refund confirmed by hand", "order_id", orderID, "was", r.Status, "event_id", eventID)
	return fmt.Sprintf("confirmed the refund of order %s (%d %s in minor units, was %s) and wrote event %s",
		orderID, r.Amount, r.Currency, r.Status, eventID), nil
}

// WatchChargeByHand has the charge of the order's cancelled payment read
// again, for a person who found, after its watch was abandoned, that the
// provider may have charged it after all: the next round reads the charge
// and, if it is paid, refunds it as any late charge. It returns one line
// saying so, and an error for any payment it does not apply to.
func (s *Service) WatchChargeByHand(ctx context.Context, orderID string) (string, error) {
	if !orderUUID(orderID) {
		return "", fmt.Errorf("%q is not an order ID: it must be a lower-case hyphenated UUIDv7", orderID)
	}
	restarted, err := s.store.RestartWatch(ctx, orderID, s.now())
	switch {
	case err != nil:
		return "", err
	case !restarted:
		return "", fmt.Errorf("the charge of order %s is not watched again: that takes a cancelled payment with a charge at the provider, whose watch has ended and which has no refund of a late charge", orderID)
	}
	s.log.InfoContext(ctx, "watch of a cancelled payment's charge restarted by hand", "order_id", orderID)
	return fmt.Sprintf("watching the charge of order %s again: the next round reads it at the provider and refunds it if it was charged", orderID), nil
}

// RunResolver runs a round every interval until ctx ends. Each round stops
// by the next one, so a claim's lease (one interval or longer) outlives the
// work done under it. When ctx ends, it starts no new round and returns once
// the round in progress has finished, at most one interval later: a call to
// the provider cut short would leave a cancellation or a refund unanswered.
// Several replicas may run it: each claims different payments and refunds.
func (s *Service) RunResolver(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			// A tick that fired during the last round is ready together with
			// ctx.Done, and select picks either.
			if ctx.Err() != nil {
				return
			}
			s.measureBacklog(ctx)
			// Shutdown may have begun while measuring.
			if ctx.Err() != nil {
				return
			}
			// Detached from ctx, so the round in progress finishes on shutdown.
			round, cancel := context.WithTimeout(context.WithoutCancel(ctx), interval)
			s.round(round, interval)
			cancel()
		}
	}
}

// round settles pending payments, refunds late charges and reads cancelled
// payments' charges, each kind of work in workers of its own, so that a
// backlog of one kind never keeps another from its turn: a due refund is
// requested however many slow reads are due beside it.
func (s *Service) round(ctx context.Context, lease time.Duration) {
	var late sync.WaitGroup
	late.Go(func() { s.RefundLateCharges(ctx) })
	late.Go(func() { s.WatchCancelled(ctx) })
	s.ResolvePending(ctx, lease)
	late.Wait()
}

// measureBacklog sets the backlog gauges before a round, with its own
// deadline, so the gauges keep moving while rounds run out of time.
func (s *Service) measureBacklog(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	age, err := s.store.OldestPending(ctx)
	if err != nil {
		s.log.WarnContext(ctx, "measure pending backlog failed", "error", err)
		return
	}
	oldestPending.Set(age.Seconds())
	needsAttention, age, err := s.store.RefundBacklog(ctx, s.now())
	if err != nil {
		s.log.WarnContext(ctx, "measure refund backlog failed", "error", err)
		return
	}
	refundsNeedingAttention.Set(float64(needsAttention))
	oldestUnsettledRefund.Set(age.Seconds())
}
