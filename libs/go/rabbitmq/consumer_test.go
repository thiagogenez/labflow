package rabbitmq_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/thiagogenez/labflow/libs/go/rabbitmq"
	"github.com/thiagogenez/labflow/libs/go/rabbitmqtest"
)

const deadLetterSuffix = ".dead-letter"

// queueName returns a name for a queue of the test's own.
func queueName() string { return fmt.Sprintf("test-%d", time.Now().UnixNano()) }

// declare creates the quorum queue and the queue its dead letters go to, the
// first one's name with ".dead-letter"; both are deleted when the test ends.
func declare(t *testing.T, name string, more ...amqp.Table) {
	t.Helper()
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
}

// testQueue declares a queue of the test's own and returns its name.
func testQueue(t *testing.T, more ...amqp.Table) string {
	t.Helper()
	name := queueName()
	declare(t, name, more...)
	return name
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

// send puts a message on a queue through the default exchange.
func send(t *testing.T, queue, body string) {
	t.Helper()
	err := rabbitmqtest.Admin(t).PublishWithContext(t.Context(), "", queue, true, false,
		amqp.Publishing{DeliveryMode: amqp.Persistent, Body: []byte(body)})
	if err != nil {
		t.Fatal(err)
	}
}

// empty fails the test unless the queue holds no message waiting.
func empty(t *testing.T, queue string) {
	t.Helper()
	q, err := rabbitmqtest.Admin(t).QueueDeclarePassive(queue, true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if q.Messages != 0 {
		t.Errorf("%d messages wait on %s, want none", q.Messages, queue)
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
		case <-time.After(20 * time.Second):
			t.Error("the consumer did not stop")
		}
	}
	t.Cleanup(stop)
	return stop
}

// receive waits, 10 seconds unless told otherwise, for the next value a
// handler passed on.
func receive[T any](t *testing.T, got <-chan T, within ...time.Duration) T {
	t.Helper()
	select {
	case v := <-got:
		return v
	case <-time.After(append(within, 10*time.Second)[0]):
		t.Fatal("the handler was not called in time")
		panic("unreachable")
	}
}

// failedDeliveries is how often the broker counted a failed delivery of the
// message: its x-delivery-count header, absent before the first.
func failedDeliveries(d amqp.Delivery) any {
	if n, counted := d.Headers["x-delivery-count"]; counted {
		return n
	}
	return int64(0)
}

// lockedBuffer is a log a test reads while a consumer writes it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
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
	empty(t, queue) // both were acknowledged: nothing came back at the stop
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
		// 300 ms after the first failure, then 600 ms: twice the minimum, the
		// maximum too. Only the least each wait may be is checked: a busy
		// machine makes either longer.
		if a, b := second.Sub(first), third.Sub(second); a < 280*time.Millisecond || b < 580*time.Millisecond {
			t.Errorf("redelivered after %s and %s, want at least 300 ms and then 600 ms", a, b)
		}
	})

	t.Run("LCO-11 while a message waits for its redelivery the next one is handled", func(t *testing.T) {
		queue := testQueue(t)
		delayedRetry(t, queue, 3000, 3000, 5)
		got, sent := make(chan string, 10), make(chan struct{})
		consume(t, queue, func(_ context.Context, body []byte) error {
			got <- string(body)
			if string(body) == "waits" {
				<-sent // the next message is on the queue before this one goes back
				return rabbitmq.Later("not yet")
			}
			return nil
		})
		send(t, queue, "waits")
		if first := receive(t, got); first != "waits" {
			t.Fatalf("handled %q first, want waits", first)
		}
		send(t, queue, "next")
		close(sent)
		// The order is the proof: "waits" went back to the queue with "next"
		// behind it, and waits there 3 seconds while "next" is handled.
		if second, third := receive(t, got), receive(t, got); second != "next" || third != "waits" {
			t.Fatalf("handled %q then %q after the first return, want next and then waits again", second, third)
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
		first, second, third := receive(t, at), receive(t, at), receive(t, at)
		if a, b := second.Sub(first), third.Sub(second); a < 950*time.Millisecond || b < 1950*time.Millisecond {
			t.Errorf("handled again after %s and then %s, want at least 1 s and then 2 s", a, b)
		}
		stop()
		empty(t, queue)
		empty(t, queue+deadLetterSuffix)
	})

	t.Run("LCO-16 a message held longer than the queue's consumer timeout stays in hand, and the subscription with it", func(t *testing.T) {
		// The queue would take a delivery back after 5 seconds; the consumer
		// asks for 7 days, as long as an event is processed for.
		queue := testQueue(t, amqp.Table{"x-consumer-timeout": int32(5000)})
		var outageEnds time.Time // 12 seconds after the handler is first called
		got := make(chan string, 20)
		consume(t, queue, func(_ context.Context, body []byte) error {
			if outageEnds.IsZero() {
				outageEnds = time.Now().Add(12 * time.Second)
			}
			if time.Now().Before(outageEnds) {
				return rabbitmq.Outage(errors.New("database unreachable"))
			}
			got <- string(body)
			return nil
		})
		send(t, queue, "first")
		if body := receive(t, got, 60*time.Second); body != "first" {
			t.Fatalf("handled %q, want first", body)
		}
		send(t, queue, "second")
		// Had the broker cancelled the subscription, the consumer would
		// first wait out a pause before it subscribed again.
		if body := receive(t, got, 5*time.Second); body != "second" {
			t.Fatalf("handled %q next, want second", body)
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

func TestConsumerStopsWithoutFailingADelivery(t *testing.T) {
	t.Run("LCO-19 a stop returns the message held through an outage, with no failed delivery", func(t *testing.T) {
		queue := testQueue(t)
		called := make(chan struct{}, 10)
		stop := consume(t, queue, func(context.Context, []byte) error {
			called <- struct{}{}
			return rabbitmq.Outage(errors.New("database unreachable"))
		})
		send(t, queue, "held")
		receive(t, called)
		began := time.Now()
		stop()
		if took := time.Since(began); took > 5*time.Second {
			t.Errorf("the stop took %s, want it not to wait out the outage", took)
		}
		if d := rabbitmqtest.Get(t, queue); string(d.Body) != "held" || failedDeliveries(d) != int64(0) {
			t.Fatalf("the queue holds %q with %v failed deliveries, want held with none", d.Body, failedDeliveries(d))
		}
	})

	t.Run("LCO-19 a stop takes no new message: the one in hand is finished, undisturbed, and the next stays, with no failed delivery", func(t *testing.T) {
		queue := testQueue(t)
		started, finish := make(chan struct{}), make(chan struct{})
		type inHand struct {
			err  error         // the handler's context, once the stop was asked
			left time.Duration // until that context's deadline, when the handler began
		}
		first := make(chan inHand, 1)
		handled := make(chan string, 10)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stopped := make(chan struct{})
		c := rabbitmq.NewConsumer(rabbitmqtest.URL(t, "admin"), "consumer of "+queue, queue, func(ctx context.Context, body []byte) error {
			if string(body) == "first" {
				deadline, _ := ctx.Deadline()
				left := time.Until(deadline)
				close(started)
				<-finish
				first <- inHand{ctx.Err(), left}
			}
			handled <- string(body)
			return nil
		}, slog.New(slog.DiscardHandler))
		go func() { c.Run(ctx); close(stopped) }()
		send(t, queue, "first")
		send(t, queue, "second")
		receive(t, started)
		cancel() // the stop is asked while the first is in hand
		close(finish)
		receive(t, stopped, 20*time.Second)
		if h := receive(t, first); h.err != nil || h.left <= 0 || h.left > 15*time.Second {
			t.Errorf("the handler in hand saw its context end with %v and had %s; want it left to finish, within 15 s", h.err, h.left)
		}
		if len(handled) != 1 || <-handled != "first" {
			t.Fatalf("handled %d messages after the stop was asked, want only the first", len(handled)+1)
		}
		if d := rabbitmqtest.Get(t, queue); string(d.Body) != "second" || failedDeliveries(d) != int64(0) {
			t.Fatalf("the queue holds %q with %v failed deliveries, want second with none", d.Body, failedDeliveries(d))
		}
	})

	t.Run("LCO-19 a stop does not wait for a broker that has stopped answering", func(t *testing.T) {
		queue := testQueue(t)
		got := make(chan string, 1)
		stop := consume(t, queue, func(_ context.Context, body []byte) error {
			got <- string(body)
			return nil
		})
		send(t, queue, "before")
		receive(t, got) // the consumer is subscribed
		rabbitmqtest.Pause(t)
		began := time.Now()
		stop()
		if took := time.Since(began); took > 5*time.Second {
			t.Errorf("the stop took %s with the broker frozen, want about 2 s: 1 s for the cancellation and 1 s for the close", took)
		}
	})
}

// closeConnection has the broker close the connection of the queue's
// consumer: the one whose client properties carry the name consume gave it.
// Each line rabbitmqctl prints is a process ID, a tab, and the properties.
func closeConnection(t *testing.T, queue string) {
	t.Helper()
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
		closeConnection(t, queue)
		send(t, queue, "after")
		if body := receive(t, got); body != "after" {
			t.Fatalf("handled %q after its connection was closed, want after", body)
		}
	})

	t.Run("LCO-20 a consumer that loses its connection while it holds a message through an outage lets go of it and consumes again", func(t *testing.T) {
		queue := testQueue(t)
		// The held message, a failed delivery once its connection is lost,
		// comes back 3 seconds later; the next one comes first.
		delayedRetry(t, queue, 3000, 3000, 5)
		holding, got := make(chan struct{}, 50), make(chan string, 1)
		consume(t, queue, func(_ context.Context, body []byte) error {
			if string(body) == "held" {
				holding <- struct{}{}
				return rabbitmq.Outage(errors.New("database unreachable"))
			}
			got <- string(body)
			return nil
		})
		send(t, queue, "held")
		receive(t, holding)
		closeConnection(t, queue)
		send(t, queue, "next")
		if body := receive(t, got); body != "next" {
			t.Fatalf("handled %q, want next", body)
		}
	})

	t.Run("LCO-20 a consumer that could not subscribe keeps trying and consumes once it can", func(t *testing.T) {
		queue := queueName() // not declared yet: subscribing is refused
		got := make(chan string, 1)
		var logged lockedBuffer
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		c := rabbitmq.NewConsumer(rabbitmqtest.URL(t, "admin"), "consumer of "+queue, queue, func(_ context.Context, body []byte) error {
			got <- string(body)
			return nil
		}, slog.New(slog.NewTextHandler(&logged, nil)))
		go func() { c.Run(ctx); close(done) }()
		t.Cleanup(func() { cancel(); receive(t, done, 20*time.Second) })
		for deadline := time.Now().Add(10 * time.Second); !strings.Contains(logged.String(), "no RabbitMQ subscription"); time.Sleep(20 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("the consumer did not report a failed subscription within 10 seconds")
			}
		}
		declare(t, queue)
		send(t, queue, "at last")
		if body := receive(t, got, 20*time.Second); body != "at last" {
			t.Fatalf("handled %q, want at last", body)
		}
	})
}

func TestConsumerCountsWhatBecomesOfEachDelivery(t *testing.T) {
	queue := testQueue(t)
	delayedRetry(t, queue, 100, 100, 5)
	settled := func(outcome string) float64 {
		return testutil.ToFloat64(rabbitmq.SettledDeliveries.WithLabelValues(queue, outcome))
	}
	holding := func() float64 { return testutil.ToFloat64(rabbitmq.HoldingMessage.WithLabelValues(queue)) }
	// until waits for a condition another goroutine brings about.
	until := func(what string, met func() bool) {
		t.Helper()
		for deadline := time.Now().Add(20 * time.Second); !met(); time.Sleep(20 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("after 20 seconds: %s", what)
			}
		}
	}
	answers := map[string]error{
		"handled": nil, "unwanted": rabbitmq.Reject("never"), "early": rabbitmq.Later("not yet"),
		"broken": errors.New("a defect"), "held": rabbitmq.Outage(errors.New("database unreachable")),
	}
	var outageOver atomic.Bool
	handle := func(_ context.Context, body []byte) error {
		if string(body) == "held" && outageOver.Load() {
			return nil
		}
		return answers[string(body)]
	}

	before := testutil.CollectAndCount(rabbitmq.SettledDeliveries)
	t.Run("LCO-22 the holding gauge and every outcome are exported as 0 from the start", func(t *testing.T) {
		rabbitmq.NewConsumer(rabbitmqtest.URL(t, "admin"), "unused", queue, handle, slog.New(slog.DiscardHandler))
		if added := testutil.CollectAndCount(rabbitmq.SettledDeliveries) - before; added != 4 {
			t.Fatalf("a new consumer exports %d outcomes of its queue, want 4", added)
		}
		if got := holding(); got != 0 {
			t.Errorf("rabbitmq_consumer_holding starts at %v, want 0", got)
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
	t.Run("LCO-22 no delivery is counted under another outcome than the four exported at the start", func(t *testing.T) {
		if added := testutil.CollectAndCount(rabbitmq.SettledDeliveries) - before; added != 4 {
			t.Fatalf("the queue has %d outcomes after every one happened, want 4", added)
		}
	})
}
