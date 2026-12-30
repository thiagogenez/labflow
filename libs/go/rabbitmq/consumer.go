package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	// consumerTag names the one consumer of a Consumer's channel.
	consumerTag = "consumer"
	// handleTimeout bounds one call of a handler.
	handleTimeout = 15 * time.Second
)

// Handler processes the body of one message. What it returns decides what
// becomes of the message:
//
//   - nil: it is acknowledged;
//   - Reject: it can never be processed, and goes to the dead-letter queue;
//   - Later: it cannot be processed yet, and goes back to its queue as a
//     failed delivery, for the queue's policy to deliver again;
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
	return &Consumer{url: url, name: name, queue: queue, handle: handle, log: log}
}

// Run consumes until ctx ends or the subscription is lost.
func (c *Consumer) Run(ctx context.Context) {
	if err := c.consume(ctx); err != nil && ctx.Err() == nil {
		c.log.WarnContext(ctx, "no RabbitMQ subscription", "queue", c.queue, "error", err)
	}
}

// consume subscribes and settles deliveries until ctx ends, and returns why
// the subscription ended otherwise.
func (c *Consumer) consume(ctx context.Context) error {
	props := amqp.NewConnectionProperties()
	props.SetClientConnectionName(c.name)
	conn, err := amqp.DialConfig(c.url, amqp.Config{Properties: props, Dial: amqp.DefaultDial(dialTimeout)})
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }() // nothing is left to recover from a failed close
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	// One unacknowledged delivery at a time.
	if err := ch.Qos(1, 0, false); err != nil {
		return err
	}
	deliveries, err := ch.Consume(c.queue, consumerTag, false, false, false, false, nil)
	if err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case d, open := <-deliveries:
			if !open {
				return errors.New("the subscription was lost")
			}
			c.settle(ctx, d)
		}
	}
}

// settle calls the handler and tells the broker what became of the delivery.
// The handler's context does not end with ctx, so work in progress at a stop
// finishes on its own within handleTimeout.
func (c *Consumer) settle(ctx context.Context, d amqp.Delivery) {
	handling, cancel := context.WithTimeout(context.WithoutCancel(ctx), handleTimeout)
	err := c.handle(handling, d.Body)
	cancel()
	switch {
	case err == nil:
		err = d.Ack(false)
	case errors.Is(err, ErrReject):
		c.log.WarnContext(ctx, "rejected a message", "queue", c.queue, "reason", err)
		err = d.Reject(false)
	case errors.Is(err, ErrLater):
		// basic.reject, not basic.nack: RabbitMQ applies a queue's delayed
		// retry and delivery limit to failed deliveries only.
		c.log.InfoContext(ctx, "returned a message for a later delivery", "queue", c.queue, "reason", err)
		err = d.Reject(true)
	default:
		c.log.ErrorContext(ctx, "failed to process a message", "queue", c.queue, "error", err)
		err = d.Reject(true)
	}
	if err != nil {
		// The channel is gone: the broker returns the message itself.
		c.log.WarnContext(ctx, "could not settle a message", "queue", c.queue, "error", err)
	}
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
