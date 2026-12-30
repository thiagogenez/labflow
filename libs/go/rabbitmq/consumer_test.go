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

// delayedRetry gives the queue a policy of the shape the order-api queue
// has, with delays in milliseconds short enough for a test, until the test
// ends.
func delayedRetry(t *testing.T, queue string, minDelay, maxDelay, limit int) {
	t.Helper()
	definition := fmt.Sprintf(`{"delayed-retry-type":"failed","delayed-retry-min":%d,"delayed-retry-max":%d,"delivery-limit":%d}`, minDelay, maxDelay, limit)
	rabbitmqtest.Exec(t, "rabbitmqctl", "set_policy", "-p", rabbitmqtest.Vhost, "--apply-to", "quorum_queues", queue, "^"+queue+"$", definition)
	t.Cleanup(func() { rabbitmqtest.Exec(t, "rabbitmqctl", "clear_policy", "-p", rabbitmqtest.Vhost, queue) })
}

func TestConsumerLeavesTheWaitToTheQueue(t *testing.T) {
	t.Run("LCO-12 a message answered Later is redelivered after the policy's growing delays and dead-lettered past its limit", func(t *testing.T) {
		queue := testQueue(t)
		delayedRetry(t, queue, 300, 600, 2)
		at := make(chan time.Time, 10)
		consume(t, queue, func(context.Context, []byte) error {
			at <- time.Now()
			return rabbitmq.Later("not yet")
		})
		send(t, queue, "early")
		d := rabbitmqtest.Get(t, queue+deadLetterSuffix)
		if string(d.Body) != "early" || d.Headers["x-first-death-reason"] != "delivery_limit" || len(at) != 3 {
			t.Fatalf("dead-lettered %q for %v after %d deliveries; want early, delivery_limit, 3 (the first and 2 more)",
				d.Body, d.Headers["x-first-death-reason"], len(at))
		}
		first, second, third := <-at, <-at, <-at
		// 300 ms after the first failure, then 600 ms: twice the minimum, the maximum too.
		if a, b := second.Sub(first), third.Sub(second); a < 280*time.Millisecond || b < 580*time.Millisecond || a > b {
			t.Errorf("redelivered after %s and %s, want at least 300 ms and then 600 ms", a, b)
		}
	})

	t.Run("LCO-11 while a message waits for its redelivery the next one is handled", func(t *testing.T) {
		queue := testQueue(t)
		delayedRetry(t, queue, 1500, 1500, 5)
		got := make(chan string, 10)
		consume(t, queue, func(_ context.Context, body []byte) error {
			got <- string(body)
			if string(body) == "waits" {
				return rabbitmq.Later("not yet")
			}
			return nil
		})
		send(t, queue, "waits")
		if first := receive(t, got); first != "waits" {
			t.Fatalf("handled %q first, want waits", first)
		}
		sent := time.Now()
		send(t, queue, "next")
		if second, after := receive(t, got), time.Since(sent); second != "next" || after > time.Second {
			t.Fatalf("handled %q %s after it was sent; want next, well within the other's 1.5 s wait", second, after)
		}
		if third := receive(t, got); third != "waits" {
			t.Fatalf("handled %q third, want waits again", third)
		}
	})
}
