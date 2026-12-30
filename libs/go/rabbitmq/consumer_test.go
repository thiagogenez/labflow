package rabbitmq_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/thiagogenez/labflow/libs/go/rabbitmq"
	"github.com/thiagogenez/labflow/libs/go/rabbitmqtest"
)

// testQueue declares a quorum queue of the test's own and the queue its
// dead letters go to, both deleted when the test ends, and returns the first
// one's name; the second is that name with ".dead-letter".
func testQueue(t *testing.T, more ...amqp.Table) string {
	t.Helper()
	name := fmt.Sprintf("test-%d", time.Now().UnixNano())
	admin := rabbitmqtest.Admin(t)
	// Dead letters go through the default exchange, to the queue named.
	main := amqp.Table{"x-queue-type": "quorum", "x-dead-letter-exchange": "", "x-dead-letter-routing-key": name + deadLetterSuffix}
	for _, args := range more {
		maps.Copy(main, args)
	}
	for queue, args := range map[string]amqp.Table{name + deadLetterSuffix: {"x-queue-type": "quorum"}, name: main} {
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
	q, err := rabbitmqtest.Admin(t).QueueDeclarePassive(queue, true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	return q.Messages
}

// empty fails the test unless the queue holds no message waiting.
func empty(t *testing.T, queue string) {
	t.Helper()
	if n := ready(t, queue); n != 0 {
		t.Errorf("%d messages wait on %s, want none", n, queue)
	}
}

// consume runs a consumer on the queue, as the broker's administrator, until
// the returned stop is called, which waits for it to end.
func consume(t *testing.T, queue string, handle rabbitmq.Handler) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	c := rabbitmq.NewConsumer(rabbitmqtest.URL(t, "admin"), "consumer of "+queue, queue, handle, slog.New(slog.DiscardHandler))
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

func TestConsumerHoldsAMessageThroughAnOutage(t *testing.T) {
	t.Run("LCO-16 a message whose handler reports an outage is handled again after 1 second, then 2, with no failed delivery", func(t *testing.T) {
		queue := testQueue(t)
		// With a limit of 1, a second failed delivery would dead-letter the message.
		delayedRetry(t, queue, 100, 100, 1)
		at := make(chan time.Time, 5)
		calls := 0 // the consumer calls its handler from one goroutine
		stop := consume(t, queue, func(context.Context, []byte) error {
			at <- time.Now()
			if calls++; calls < 3 {
				return rabbitmq.Outage(errors.New("database unreachable"))
			}
			return nil
		})
		send(t, queue, "held")
		first, second, third := <-at, <-at, <-at
		if a, b := second.Sub(first), third.Sub(second); a < 950*time.Millisecond || a > 1800*time.Millisecond || b < 1950*time.Millisecond || b > 3*time.Second {
			t.Errorf("handled again after %s and then %s, want about 1 s and then 2 s", a, b)
		}
		stop()
		empty(t, queue)
		empty(t, queue+deadLetterSuffix)
	})

	t.Run("LCO-16 a message held longer than the queue's consumer timeout stays in hand, and the subscription with it", func(t *testing.T) {
		// The queue would take a delivery back after 5 seconds; the consumer
		// asks for 7 days, as long as an event is processed for.
		queue := testQueue(t, amqp.Table{"x-consumer-timeout": int32(5000)})
		outageEnds := time.Now().Add(12 * time.Second)
		got := make(chan string, 20)
		consume(t, queue, func(_ context.Context, body []byte) error {
			if time.Now().Before(outageEnds) {
				return rabbitmq.Outage(errors.New("database unreachable"))
			}
			got <- string(body)
			return nil
		})
		send(t, queue, "first")
		select {
		case body := <-got:
			if body != "first" {
				t.Fatalf("handled %q, want first", body)
			}
		case <-time.After(40 * time.Second):
			t.Fatal("the held message was never handled")
		}
		send(t, queue, "second")
		select {
		case body := <-got:
			if body != "second" {
				t.Fatalf("handled %q next, want second", body)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("the next message waited: the subscription was lost")
		}
		empty(t, queue+deadLetterSuffix)
	})
}

func TestConsumerReturnsADefectAsAFailedDelivery(t *testing.T) {
	t.Run("LCO-18 a message whose handler fails for another reason goes back as a failed delivery, up to the queue's limit", func(t *testing.T) {
		queue := testQueue(t)
		delayedRetry(t, queue, 100, 100, 1)
		calls := make(chan struct{}, 10)
		consume(t, queue, func(context.Context, []byte) error {
			calls <- struct{}{}
			return errors.New("a defect")
		})
		send(t, queue, "broken")
		d := rabbitmqtest.Get(t, queue+deadLetterSuffix)
		if string(d.Body) != "broken" || d.Headers["x-first-death-reason"] != "delivery_limit" || len(calls) != 2 {
			t.Fatalf("dead-lettered %q for %v after %d deliveries; want broken, delivery_limit, 2", d.Body, d.Headers["x-first-death-reason"], len(calls))
		}
	})
}

// failedDeliveries is how often the broker counted a failed delivery of the
// message: its x-delivery-count header, absent before the first.
func failedDeliveries(d amqp.Delivery) any {
	if n, counted := d.Headers["x-delivery-count"]; counted {
		return n
	}
	return int64(0)
}

func TestConsumerStopsWithoutFailingADelivery(t *testing.T) {
	t.Run("LCO-19 a stop returns the message held through an outage, with no failed delivery", func(t *testing.T) {
		queue := testQueue(t)
		called := make(chan struct{}, 10)
		stop := consume(t, queue, func(context.Context, []byte) error {
			called <- struct{}{}
			return rabbitmq.Outage(errors.New("database unreachable"))
		})
		send(t, queue, "held")
		<-called
		began := time.Now()
		stop()
		if took := time.Since(began); took > 3*time.Second {
			t.Errorf("the stop took %s, want it not to wait out the outage", took)
		}
		if d := rabbitmqtest.Get(t, queue); string(d.Body) != "held" || failedDeliveries(d) != int64(0) {
			t.Fatalf("the queue holds %q with %v failed deliveries, want held with none", d.Body, failedDeliveries(d))
		}
	})

	t.Run("LCO-19 a stop takes no new message: the one in hand is finished and the next stays, with no failed delivery", func(t *testing.T) {
		queue := testQueue(t)
		started, finish := make(chan struct{}), make(chan struct{})
		handled := make(chan string, 10)
		stop := consume(t, queue, func(_ context.Context, body []byte) error {
			if string(body) == "first" {
				close(started)
				<-finish
			}
			handled <- string(body)
			return nil
		})
		send(t, queue, "first")
		send(t, queue, "second")
		<-started
		stopped := make(chan struct{})
		go func() { stop(); close(stopped) }()
		time.Sleep(200 * time.Millisecond) // the stop is asked while the first is in hand
		close(finish)
		<-stopped
		if len(handled) != 1 || <-handled != "first" {
			t.Fatalf("handled %d messages after the stop was asked, want only the first", len(handled)+1)
		}
		if d := rabbitmqtest.Get(t, queue); string(d.Body) != "second" || failedDeliveries(d) != int64(0) {
			t.Fatalf("the queue holds %q with %v failed deliveries, want second with none", d.Body, failedDeliveries(d))
		}
	})
}

func TestConsumerConnectsAgain(t *testing.T) {
	t.Run("LCO-20 a consumer whose connection the broker closes connects again and goes on consuming", func(t *testing.T) {
		queue := testQueue(t)
		got := make(chan string, 2)
		consume(t, queue, func(_ context.Context, body []byte) error {
			got <- string(body)
			return nil
		})
		send(t, queue, "before")
		receive(t, got)
		// The connection is the one whose client properties carry the name
		// the consumer gave it; each line is a process ID, a tab, and them.
		out := rabbitmqtest.Exec(t, "rabbitmqctl", "-q", "list_connections", "pid", "client_properties")
		closed := 0
		for line := range strings.SplitSeq(out, "\n") {
			if pid, properties, found := strings.Cut(line, "\t"); found && strings.Contains(properties, "consumer of "+queue) {
				rabbitmqtest.Exec(t, "rabbitmqctl", "close_connection", pid, "closed by the test")
				closed++
			}
		}
		if closed != 1 {
			t.Fatalf("closed %d connections named after the consumer, want 1: %s", closed, out)
		}
		began := time.Now()
		send(t, queue, "after")
		if body, took := receive(t, got), time.Since(began); body != "after" || took < 500*time.Millisecond {
			t.Fatalf("handled %q %s after its connection was closed; want after, and not before the first wait of 1 s", body, took)
		}
	})
}

// metric reads a series of the process's default registry, or -1 when it is
// not exported.
func metric(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, m := range family.GetMetric() {
			got := map[string]string{}
			for _, l := range m.GetLabel() {
				got[l.GetName()] = l.GetValue()
			}
			if maps.Equal(got, labels) {
				if c := m.GetCounter(); c != nil {
					return c.GetValue()
				}
				return m.GetGauge().GetValue()
			}
		}
	}
	return -1
}

func TestConsumerCountsWhatBecomesOfEachDelivery(t *testing.T) {
	queue := testQueue(t)
	delayedRetry(t, queue, 100, 100, 5)
	settled := func(outcome string) float64 {
		return metric(t, "rabbitmq_consumer_deliveries_total", map[string]string{"queue": queue, "outcome": outcome})
	}
	holding := func() float64 { return metric(t, "rabbitmq_consumer_holding", map[string]string{"queue": queue}) }
	// until waits for a condition another goroutine brings about.
	until := func(what string, met func() bool) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); !met(); time.Sleep(20 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("after 10 seconds: %s", what)
			}
		}
	}
	answers := map[string]error{
		"handled": nil, "unwanted": rabbitmq.Reject("never"), "early": rabbitmq.Later("not yet"),
		"broken": errors.New("a defect"), "held": rabbitmq.Outage(errors.New("database unreachable")),
	}
	var outageOver atomic.Bool
	seen := make(chan string, 50)
	handle := func(_ context.Context, body []byte) error {
		seen <- string(body)
		if string(body) == "held" && outageOver.Load() {
			return nil
		}
		return answers[string(body)]
	}

	t.Run("LCO-22 the holding gauge is exported as 0 from the start", func(t *testing.T) {
		rabbitmq.NewConsumer(rabbitmqtest.URL(t, "admin"), "unused", queue, handle, slog.New(slog.DiscardHandler))
		if got := holding(); got != 0 {
			t.Fatalf("rabbitmq_consumer_holding is %v before the consumer runs, want 0", got)
		}
	})
	stop := consume(t, queue, handle)
	t.Run("LCO-22 an acknowledged delivery counts as acked", func(t *testing.T) {
		send(t, queue, "handled")
		until("acked is not 1", func() bool { return settled("acked") == 1 })
	})
	t.Run("LCO-22 a rejected delivery counts as dead_lettered", func(t *testing.T) {
		send(t, queue, "unwanted")
		until("dead_lettered is not 1", func() bool { return settled("dead_lettered") == 1 })
	})
	t.Run("LCO-22 a delivery returned for later and one that failed on a defect each count as failed, every time", func(t *testing.T) {
		send(t, queue, "early")
		// The first delivery and 5 more, until the queue's limit dead-letters it.
		until("failed is not 6", func() bool { return settled("failed") == 6 })
		send(t, queue, "broken")
		until("failed is not 12", func() bool { return settled("failed") == 12 })
	})
	t.Run("LCO-22 the holding gauge is 1 through an outage and 0 once the handler answers otherwise", func(t *testing.T) {
		send(t, queue, "held")
		until("holding is not 1", func() bool { return holding() == 1 })
		outageOver.Store(true)
		until("holding is not back to 0", func() bool { return holding() == 0 })
		until("acked is not 2", func() bool { return settled("acked") == 2 })
	})
	t.Run("LCO-22 a delivery given back at a stop counts as returned, and the gauge is 0 again", func(t *testing.T) {
		outageOver.Store(false)
		send(t, queue, "held")
		until("holding is not 1", func() bool { return holding() == 1 })
		stop()
		if returned, held := settled("returned"), holding(); returned != 1 || held != 0 {
			t.Fatalf("returned counted %v times and holding is %v, want 1 and 0", returned, held)
		}
	})
}
