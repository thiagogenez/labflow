package rabbitmq_test

import (
	"context"
	"fmt"
	"log/slog"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/thiagogenez/labflow/libs/go/rabbitmq"
	"github.com/thiagogenez/labflow/libs/go/rabbitmqtest"
)

// testQueue declares a quorum queue of the test's own and the queue its
// dead letters go to, both deleted when the test ends, and returns the first
// one's name; the second is that name with ".dead-letter".
func testQueue(t *testing.T) string {
	t.Helper()
	name := fmt.Sprintf("test-%d", time.Now().UnixNano())
	admin := rabbitmqtest.Admin(t)
	for queue, args := range map[string]amqp.Table{
		name + deadLetterSuffix: {"x-queue-type": "quorum"},
		// Dead letters go through the default exchange, to the queue named.
		name: {"x-queue-type": "quorum", "x-dead-letter-exchange": "", "x-dead-letter-routing-key": name + deadLetterSuffix},
	} {
		if _, err := admin.QueueDeclare(queue, true, false, false, false, args); err != nil {
			t.Fatal(err)
		}
		// Registered after the channel's own cleanup, so it runs before it.
		t.Cleanup(func() {
			if _, err := admin.QueueDelete(queue, false, false, false); err != nil {
				t.Errorf("delete %s: %v", queue, err)
			}
		})
	}
	return name
}

const deadLetterSuffix = ".dead-letter"

// send puts a message on a queue through the default exchange.
func send(t *testing.T, queue, body string) {
	t.Helper()
	err := rabbitmqtest.Admin(t).PublishWithContext(t.Context(), "", queue, true, false,
		amqp.Publishing{DeliveryMode: amqp.Persistent, Body: []byte(body)})
	if err != nil {
		t.Fatal(err)
	}
}

// ready returns how many messages wait on the queue, delivered to nobody.
func ready(t *testing.T, queue string) int {
	t.Helper()
	q, err := rabbitmqtest.Admin(t).QueueDeclarePassive(queue, true, false, false, false, amqp.Table{"x-queue-type": "quorum"})
	if err != nil {
		t.Fatal(err)
	}
	return q.Messages
}

// consume runs a consumer on the queue, as the broker's administrator, until
// the returned stop is called, which waits for it to end.
func consume(t *testing.T, queue string, handle rabbitmq.Handler) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	c := rabbitmq.NewConsumer(rabbitmqtest.URL(t, "admin"), "test", queue, handle, slog.New(slog.DiscardHandler))
	go func() {
		c.Run(ctx)
		close(done)
	}()
	stop = func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("the consumer did not stop")
		}
	}
	t.Cleanup(stop)
	return stop
}

// receive waits for the next body a handler passed on.
func receive(t *testing.T, got <-chan string) string {
	t.Helper()
	select {
	case body := <-got:
		return body
	case <-time.After(10 * time.Second):
		t.Fatal("the handler was not called")
		return ""
	}
}

func TestConsumerAcknowledgesWhatItsHandlerHandled(t *testing.T) {
	queue := testQueue(t)
	got := make(chan string, 2)
	stop := consume(t, queue, func(_ context.Context, body []byte) error {
		got <- string(body)
		return nil
	})
	send(t, queue, "first")
	send(t, queue, "second")
	if a, b := receive(t, got), receive(t, got); a != "first" || b != "second" {
		t.Fatalf("handled %q then %q, want first then second", a, b)
	}
	stop()
	if n := ready(t, queue); n != 0 {
		t.Errorf("%d messages are back on the queue after the consumer stopped, want none: both were acknowledged", n)
	}
}

func TestConsumerDeadLettersWhatItsHandlerRejects(t *testing.T) {
	t.Run("LCO-13 a message its handler rejects goes to the dead-letter queue at once, undelivered again", func(t *testing.T) {
		queue := testQueue(t)
		got := make(chan string, 2)
		consume(t, queue, func(_ context.Context, body []byte) error {
			got <- string(body)
			return rabbitmq.Reject("never to be processed")
		})
		send(t, queue, "unwanted")
		receive(t, got)
		d := rabbitmqtest.Get(t, queue+deadLetterSuffix)
		if string(d.Body) != "unwanted" || d.Headers["x-first-death-reason"] != "rejected" || len(got) != 0 {
			t.Fatalf("dead-lettered %q for %v after %d more deliveries; want unwanted, rejected, none",
				d.Body, d.Headers["x-first-death-reason"], len(got))
		}
	})
}
