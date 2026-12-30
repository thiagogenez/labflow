package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	amqp "github.com/rabbitmq/amqp091-go"
)

// The consumer's metrics have the names and meanings of the Python
// consumer's (libs/python), so one dashboard and one alert rule serve both.
var (
	settledDeliveries = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "rabbitmq_consumer_deliveries_total",
		Help: "Deliveries settled, by queue and outcome: acked, dead_lettered (rejected as unprocessable), failed (rejected back to the queue, counting towards its delivery limit) or returned (on a graceful stop).",
	}, []string{"queue", "outcome"})
	holdingMessage = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "rabbitmq_consumer_holding",
		Help: "1 while the consumer holds a message through a dependency's outage, else 0.",
	}, []string{"queue"})
)

// What became of a delivery, as rabbitmq_consumer_deliveries_total labels it.
const (
	outcomeAcked        = "acked"
	outcomeDeadLettered = "dead_lettered"
	outcomeFailed       = "failed"
	outcomeReturned     = "returned"
)

const (
	// consumerTag names the one consumer of a Consumer's channel; cancelling
	// the subscription needs it.
	consumerTag = "consumer"
	// handleTimeout bounds one call of a handler.
	handleTimeout = 15 * time.Second
	// The waits between attempts, through an outage or to connect, grow from
	// minBackoff to maxBackoff.
	minBackoff = time.Second
	maxBackoff = 30 * time.Second
	// consumerTimeout is how long the broker lets a delivery stay
	// unacknowledged before it takes it back: 7 days, the most an event is
	// processed for (D64), so a message is held through an outage of any
	// length (D69).
	consumerTimeout = 7 * 24 * time.Hour
)

// Handler processes the body of one message. What it returns decides what
// becomes of the message:
//
//   - nil: it is acknowledged;
//   - Reject: it can never be processed, and goes to the dead-letter queue;
//   - Later: it cannot be processed yet, and goes back to its queue as a
//     failed delivery, for the queue's policy to deliver again;
//   - Outage: a dependency is unavailable, so the consumer keeps the message
//     and calls the handler again after waits that grow from 1 to 30
//     seconds, which uses up no delivery;
//   - any other error: a defect, and it goes back as a failed delivery too,
//     which counts towards the queue's delivery limit.
type Handler func(ctx context.Context, body []byte) error

// Consumer consumes one queue, one message at a time, on a connection of its
// own.
type Consumer struct {
	url    string
	name   string
	queue  string
	handle Handler
	log    *slog.Logger
}

// NewConsumer returns a consumer of the queue; Run starts it. name labels
// the connection in RabbitMQ's management UI.
func NewConsumer(url, name, queue string, handle Handler, log *slog.Logger) *Consumer {
	holdingMessage.WithLabelValues(queue).Set(0) // exported before the first outage
	return &Consumer{url: url, name: name, queue: queue, handle: handle, log: log}
}

// Run consumes until ctx ends, connecting again after any failure to connect
// or subscribe and any loss of the subscription, with waits that grow from 1
// to 30 seconds and start over once a subscription was in place. When ctx
// ends it takes no new message, finishes the one in hand, and returns what
// the broker had already sent without a failed delivery.
func (c *Consumer) Run(ctx context.Context) {
	for wait := minBackoff; ; wait = nextBackoff(wait) {
		subscribed, err := c.consume(ctx)
		if ctx.Err() != nil {
			return
		}
		if subscribed {
			wait = minBackoff
		}
		c.log.WarnContext(ctx, "no RabbitMQ subscription; connecting again", "queue", c.queue, "retry_in_seconds", wait.Seconds(), "error", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

func nextBackoff(wait time.Duration) time.Duration { return min(2*wait, maxBackoff) }

// consume subscribes and settles deliveries until ctx ends. It reports
// whether the subscription was in place, and why it ended otherwise.
func (c *Consumer) consume(ctx context.Context) (subscribed bool, err error) {
	props := amqp.NewConnectionProperties()
	props.SetClientConnectionName(c.name)
	conn, err := amqp.DialConfig(c.url, amqp.Config{Properties: props, Dial: amqp.DefaultDial(dialTimeout)})
	if err != nil {
		return false, fmt.Errorf("connect to rabbitmq: %w", err)
	}
	defer func() { _ = conn.Close() }() // nothing is left to recover from a failed close
	ch, err := conn.Channel()
	if err != nil {
		return false, err
	}
	lost := ch.NotifyClose(make(chan *amqp.Error, 1))
	// One unacknowledged delivery at a time.
	if err := ch.Qos(1, 0, false); err != nil {
		return false, err
	}
	deliveries, err := ch.Consume(c.queue, consumerTag, false, false, false, false,
		amqp.Table{"x-consumer-timeout": consumerTimeout.Milliseconds()})
	if err != nil {
		return false, err
	}
	for {
		select {
		case <-ctx.Done():
			c.stop(ctx, ch, deliveries)
			return true, nil
		case d, open := <-deliveries:
			if !open {
				return true, errors.New("the subscription was lost")
			}
			if ctx.Err() != nil {
				// Both were ready, and select took the delivery: no new
				// message is handled once a stop was asked.
				c.settled(ctx, outcomeReturned, d.Nack(false, true))
				c.stop(ctx, ch, deliveries)
				return true, nil
			}
			c.settle(ctx, d, lost)
		}
	}
}

// stop ends the subscription without failing a delivery: the broker is told
// to send nothing more, and what it had already sent goes back with
// basic.nack, which it does not count. A connection closed with a delivery
// unacknowledged would count that delivery as failed. A broker that does not
// answer is given closeTimeout; it then returns the deliveries itself.
func (c *Consumer) stop(ctx context.Context, ch *amqp.Channel, deliveries <-chan amqp.Delivery) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := ch.Cancel(consumerTag, false); err != nil {
			return // the channel is gone
		}
		for d := range deliveries {
			c.settled(ctx, outcomeReturned, d.Nack(false, true))
		}
	}()
	select {
	case <-done:
	case <-time.After(closeTimeout):
		c.log.WarnContext(ctx, "the broker did not answer the consumer's stop", "queue", c.queue)
	}
}

// settle calls the handler, again and again through an outage, and tells the
// broker what became of the delivery. The handler's context does not end
// with ctx, so work in progress at a stop finishes on its own within
// handleTimeout.
func (c *Consumer) settle(ctx context.Context, d amqp.Delivery, lost <-chan *amqp.Error) {
	holding := holdingMessage.WithLabelValues(c.queue)
	defer holding.Set(0)
	var err error
	for wait := minBackoff; ; wait = nextBackoff(wait) {
		handling, cancel := context.WithTimeout(context.WithoutCancel(ctx), handleTimeout)
		err = c.handle(handling, d.Body)
		cancel()
		if !errors.Is(err, ErrOutage) {
			break
		}
		holding.Set(1)
		c.log.WarnContext(ctx, "holding a message through an outage", "queue", c.queue, "retry_in_seconds", wait.Seconds(), "reason", err)
		select {
		case <-time.After(wait):
		case reason := <-lost:
			// The broker has taken the message back already.
			c.log.WarnContext(ctx, "lost the subscription while holding a message", "queue", c.queue, "error", reason)
			return
		case <-ctx.Done():
			// Stopping: back to the queue, which basic.nack does not count
			// as a failed delivery.
			c.settled(ctx, outcomeReturned, d.Nack(false, true))
			return
		}
	}
	switch {
	case err == nil:
		c.settled(ctx, outcomeAcked, d.Ack(false))
	case errors.Is(err, ErrReject):
		c.log.WarnContext(ctx, "rejected a message", "queue", c.queue, "reason", err)
		c.settled(ctx, outcomeDeadLettered, d.Reject(false))
	case errors.Is(err, ErrLater):
		// basic.reject, not basic.nack: RabbitMQ applies a queue's delayed
		// retry and delivery limit to failed deliveries only.
		c.log.InfoContext(ctx, "returned a message for a later delivery", "queue", c.queue, "reason", err)
		c.settled(ctx, outcomeFailed, d.Reject(true))
	default:
		c.log.ErrorContext(ctx, "failed to process a message", "queue", c.queue, "error", err)
		c.settled(ctx, outcomeFailed, d.Reject(true))
	}
}

// settled counts a delivery the broker was told about. One it could not be
// told about is only logged: the channel is gone, and the broker returns the
// message itself.
func (c *Consumer) settled(ctx context.Context, outcome string, err error) {
	if err != nil {
		c.log.WarnContext(ctx, "could not settle a message", "queue", c.queue, "error", err)
		return
	}
	settledDeliveries.WithLabelValues(c.queue, outcome).Inc()
}

// ErrReject marks a handler's answer that the message can never be
// processed.
var ErrReject = errors.New("message rejected")

// Reject is a handler's answer for a message that can never be processed,
// such as one that cannot be read: the consumer rejects it, and the queue's
// policy sends it to the dead-letter queue.
func Reject(reason string) error { return fmt.Errorf("%w: %s", ErrReject, reason) }

// ErrLater marks a handler's answer that the message cannot be processed
// yet.
var ErrLater = errors.New("message returned for a later delivery")

// Later is a handler's answer for a message that cannot be processed yet,
// such as an event that arrived before what it depends on. The consumer
// returns it as a failed delivery and takes the next message; when it comes
// back, and after how many returns it is dead-lettered, is the queue's
// policy (delayed retry and delivery limit), which RabbitMQ applies to
// failed deliveries only.
func Later(reason string) error { return fmt.Errorf("%w: %s", ErrLater, reason) }

// ErrOutage marks a handler's answer that a dependency is unavailable.
var ErrOutage = errors.New("dependency unavailable")

// Outage is a handler's answer when something it depends on, such as its
// database, cannot be reached: the message is not at fault, so the consumer
// keeps it and tries again.
func Outage(err error) error { return fmt.Errorf("%w: %w", ErrOutage, err) }
