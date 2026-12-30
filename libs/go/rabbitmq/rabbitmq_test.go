package rabbitmq_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/thiagogenez/labflow/libs/go/config"
	"github.com/thiagogenez/labflow/libs/go/rabbitmq"
	"github.com/thiagogenez/labflow/libs/go/rabbitmqtest"
)

const (
	queue      = "email-worker"
	deadLetter = "email-worker.dead-letter"
	placed     = "labflow.order.placed.v1"
	// paymentFailed is order-api's event for email-worker's failure email.
	paymentFailed = "labflow.order.payment_failed.v1"
	// orderLateChargeRefunded is order-api's event for email-worker's
	// refund email.
	orderLateChargeRefunded = "labflow.order.late_charge_refunded.v1"
	// orderQueue takes payment-api's events for order-api.
	orderQueue         = "order-api"
	orderDeadLetter    = "order-api.dead-letter"
	lateChargeRefunded = "labflow.payment.late_charge_refunded.v1"
)

func TestMain(m *testing.M) { os.Exit(rabbitmqtest.Main(m.Run)) }

func newPublisher(t *testing.T) *rabbitmq.Publisher {
	t.Helper()
	rabbitmqtest.Purge(t, queue, deadLetter)
	p := rabbitmq.NewPublisher(rabbitmqtest.URL(t, "order-api"), "test")
	t.Cleanup(p.Close)
	return p
}

func messages(key string, n, size int) []rabbitmq.Message {
	msgs := make([]rabbitmq.Message, n)
	for i := range msgs {
		msgs[i] = rabbitmq.Message{ID: fmt.Sprintf("m%d", i), RoutingKey: key, Body: make([]byte, size)}
	}
	return msgs
}

func TestPublishRoutesToTheConsumerQueue(t *testing.T) {
	p := newPublisher(t)
	body := `{"specversion":"1.0","id":"e1"}`
	msgs := []rabbitmq.Message{
		{ID: "e1", RoutingKey: placed, Body: []byte(body), TTL: time.Minute},
		{ID: "e2", RoutingKey: placed, Body: []byte(body)},
	}
	for _, err := range p.Publish(t.Context(), msgs) {
		if err != nil {
			t.Fatal(err)
		}
	}
	d := rabbitmqtest.Get(t, queue)
	if d.MessageId != "e1" || d.ContentType != "application/cloudevents+json" || d.Expiration != "60000" ||
		d.DeliveryMode != amqp.Persistent || d.Exchange != rabbitmq.Exchange || d.RoutingKey != placed || string(d.Body) != body {
		t.Errorf("delivery = %+v", d)
	}
	if d := rabbitmqtest.Get(t, queue); d.Expiration != "" {
		t.Errorf("expiration without a TTL = %q", d.Expiration)
	}
}

// Each event of order-api's that only leads to an email reaches
// email-worker's queue, and not order-api's, through a binding of Docker
// Compose's definitions file, which this broker was loaded with.
func TestOrderEmailEventsAreBoundToEmailWorker(t *testing.T) {
	for _, tc := range []struct{ name, key string }{
		{"EVT-03 labflow.order.payment_failed.v1 is bound to the email-worker queue", paymentFailed},
		{"LCE-02 labflow.order.late_charge_refunded.v1 is bound to the email-worker queue", orderLateChargeRefunded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newPublisher(t)
			rabbitmqtest.Purge(t, orderQueue)
			if err := p.Publish(t.Context(), []rabbitmq.Message{{ID: "e1", RoutingKey: tc.key, Body: []byte(`{}`)}})[0]; err != nil {
				t.Fatalf("publish with routing key %s: %v", tc.key, err)
			}
			if d := rabbitmqtest.Get(t, queue); d.MessageId != "e1" || d.RoutingKey != tc.key {
				t.Errorf("the email-worker queue holds %s with key %s, want e1 with %s", d.MessageId, d.RoutingKey, tc.key)
			}
			if _, delivered, err := rabbitmqtest.Admin(t).Get(orderQueue, true); err != nil || delivered {
				t.Errorf("the event reached %s (%t, %v), which has no binding for it", orderQueue, delivered, err)
			}
		})
	}
}

func TestPublishReportsEachMessage(t *testing.T) {
	for _, tc := range []struct {
		name string
		key  string
		want string
		// closes reports that the broker closes the channel, which loses
		// the confirm of an earlier message still in flight: that message
		// is unsettled and will be published again.
		closes bool
	}{
		{name: "no queue bound", key: "labflow.order.unbound.v1", want: "NO_ROUTE"},
		{name: "routing key of another producer", key: "labflow.payment.refunded.v1", want: "ACCESS_REFUSED", closes: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newPublisher(t)
			msgs := []rabbitmq.Message{
				{ID: "ok", RoutingKey: placed, Body: []byte(`{}`)},
				{ID: "bad", RoutingKey: tc.key, Body: []byte(`{}`)},
			}
			errs := p.Publish(t.Context(), msgs)
			if errs[1] == nil || !strings.Contains(errs[1].Error(), tc.want) {
				t.Errorf("error of bad = %v, want %s", errs[1], tc.want)
			}
			if !tc.closes && errs[0] != nil {
				t.Errorf("error of ok = %v", errs[0])
			}
			// The publisher recovers, by reconnecting where the broker
			// closed the channel.
			rabbitmqtest.Purge(t, queue)
			if errs := p.Publish(t.Context(), msgs[:1]); errs[0] != nil {
				t.Errorf("next Publish: %v", errs[0])
			}
		})
	}
}

// payment-api's event reaches order-api's queue and no other, and payment-api
// may not publish order-api's routing keys, as order-api may not publish its
// (D62, D70).
func TestPaymentAPIPublishesOnlyPaymentEvents(t *testing.T) {
	rabbitmqtest.Purge(t, queue, orderQueue)
	p := rabbitmq.NewPublisher(rabbitmqtest.URL(t, "payment-api"), "test")
	t.Cleanup(p.Close)
	body := `{"specversion":"1.0","id":"late"}`
	if errs := p.Publish(t.Context(), []rabbitmq.Message{{ID: "late", RoutingKey: lateChargeRefunded, Body: []byte(body)}}); errs[0] != nil {
		t.Fatal(errs[0])
	}
	if d := rabbitmqtest.Get(t, orderQueue); d.MessageId != "late" || d.RoutingKey != lateChargeRefunded || string(d.Body) != body {
		t.Errorf("delivery = %+v", d)
	}
	if _, delivered, err := rabbitmqtest.Admin(t).Get(queue, true); err != nil || delivered {
		t.Errorf("the event reached %s (%t, %v), which has no binding for it", queue, delivered, err)
	}
	errs := p.Publish(t.Context(), []rabbitmq.Message{{ID: "forged", RoutingKey: placed, Body: []byte(`{}`)}})
	if errs[0] == nil || !strings.Contains(errs[0].Error(), "ACCESS_REFUSED") {
		t.Errorf("publishing %s as payment-api: %v, want ACCESS_REFUSED", placed, errs[0])
	}
	if _, delivered, err := rabbitmqtest.Admin(t).Get(queue, true); err != nil || delivered {
		t.Errorf("payment-api's %s reached %s (%t, %v)", placed, queue, delivered, err)
	}
}

// order-api consumes payment-api's events from its own queue, and may read
// no other: not email-worker's, whose messages carry customers' contacts,
// and no dead-letter queue, which a person redrives (D44, D62).
func TestOrderAPIConsumesOnlyFromItsQueue(t *testing.T) {
	t.Run("LCO-01 the user order-api consumes from the order-api queue and from no other", func(t *testing.T) {
		conn, err := amqp.Dial(rabbitmqtest.URL(t, "order-api"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		consume := func(queue string) error {
			ch, err := conn.Channel() // a refusal closes the channel
			if err != nil {
				t.Fatal(err)
			}
			_, err = ch.Consume(queue, "", false, false, false, false, nil)
			return err
		}
		if err := consume(orderQueue); err != nil {
			t.Fatalf("consuming from %s: %v", orderQueue, err)
		}
		for _, other := range []string{queue, deadLetter, orderDeadLetter} {
			if err := consume(other); err == nil || !strings.Contains(err.Error(), "ACCESS_REFUSED") {
				t.Errorf("consuming from %s: %v, want ACCESS_REFUSED", other, err)
			}
		}
	})
}

// A full queue refuses new messages, so the relay keeps them in the outbox
// instead of losing them. A quorum queue accepts the messages already in
// flight when it fills, so the test fills it first and then expects a
// refusal within a few publishes.
func TestPublishReportsAFullQueue(t *testing.T) {
	p := newPublisher(t)
	admin := rabbitmqtest.Admin(t)
	const key = "labflow.order.full.v1"
	_, err := admin.QueueDeclare("test-full", true, false, false, false,
		amqp.Table{"x-queue-type": "quorum", "x-max-length": 1, "x-overflow": "reject-publish"})
	if err == nil {
		err = admin.QueueBind("test-full", key, rabbitmq.Exchange, false, nil)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = rabbitmqtest.Admin(t).QueueDelete("test-full", false, false, false) })
	msgs := messages(key, 20, 1)
	if errs := p.Publish(t.Context(), msgs[:2]); errs[0] != nil {
		t.Fatal(errs[0])
	}
	for _, m := range msgs[2:] {
		if err := p.Publish(t.Context(), []rabbitmq.Message{m})[0]; err != nil {
			if !strings.Contains(err.Error(), "broker refused") {
				t.Errorf("error = %v, want a refusal", err)
			}
			return
		}
	}
	t.Error("the full queue accepted every message")
}

func TestPublishRefusesAnOversizedBatch(t *testing.T) {
	p := newPublisher(t)
	errs := p.Publish(t.Context(), make([]rabbitmq.Message, rabbitmq.MaxBatch+1))
	if len(errs) != rabbitmq.MaxBatch+1 || errs[0] == nil {
		t.Errorf("Publish = %d results, first %v", len(errs), errs[0])
	}
}

// returnsWithin runs f and fails the test unless it returns within d.
func returnsWithin(t *testing.T, d time.Duration, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		f()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(d):
		t.Errorf("still blocked after %v", d)
		// Wait for f, which shares the test's publisher, before cleanup runs.
		select {
		case <-done:
		case <-time.After(time.Minute):
			t.Fatal("never returned")
		}
	}
}

// Under a memory alarm the broker stops reading from publishers, so a large
// batch blocks on the full socket; Publish still returns by its deadline.
func TestPublishGivesUpUnderAMemoryAlarm(t *testing.T) {
	p := newPublisher(t)
	if errs := p.Publish(t.Context(), messages(placed, 1, 1)); errs[0] != nil {
		t.Fatal(errs[0])
	}
	rabbitmqtest.Exec(t, "rabbitmqctl", "set_vm_memory_high_watermark", "absolute", "10MB")
	t.Cleanup(func() { rabbitmqtest.Exec(t, "rabbitmqctl", "set_vm_memory_high_watermark", "0.6") })
	var errs []error
	returnsWithin(t, 5*time.Second, func() {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		errs = p.Publish(ctx, messages(placed, rabbitmq.MaxBatch, 128<<10))
	})
	for i, err := range errs {
		if err == nil {
			t.Fatalf("message %d accepted under the alarm", i)
		}
	}
}

// Closing a connection to a hung broker waits about a second, not for the
// broker, so shutdown stays bounded.
func TestCloseReturnsWhenTheBrokerHangs(t *testing.T) {
	p := newPublisher(t)
	if errs := p.Publish(t.Context(), messages(placed, 1, 1)); errs[0] != nil {
		t.Fatal(errs[0])
	}
	rabbitmqtest.Pause(t)
	returnsWithin(t, 3*time.Second, p.Close)
}

// A context that ends before the connection exists stops the dial and the
// handshake too, which no socket abort can reach yet.
func TestPublishHonoursAContextEndedWhileConnecting(t *testing.T) {
	p := newPublisher(t)
	rabbitmqtest.Pause(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var errs []error
	returnsWithin(t, time.Second, func() { errs = p.Publish(ctx, messages(placed, 1, 1)) })
	if errs[0] == nil {
		t.Error("published with an ended context")
	}
}

// A hung broker accepts bytes until the socket buffers fill and never
// confirms; Publish still returns at its deadline, including from a send
// blocked on a full socket.
func TestPublishGivesUpOnAHungBroker(t *testing.T) {
	p := newPublisher(t)
	if errs := p.Publish(t.Context(), messages(placed, 1, 1)); errs[0] != nil {
		t.Fatal(errs[0])
	}
	rabbitmqtest.Pause(t)
	var errs []error
	returnsWithin(t, 5*time.Second, func() {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		errs = p.Publish(ctx, messages(placed, rabbitmq.MaxBatch, 128<<10)) // 64 MiB, more than the socket buffers
	})
	for i, err := range errs {
		if err == nil {
			t.Fatalf("message %d accepted by a paused broker", i)
		}
	}
}

// The policies in the definitions template do what D49, D64 and D70 require.
func TestDefinitionsPolicies(t *testing.T) {
	out := rabbitmqtest.Exec(t, "rabbitmqctl", "-q", "list_queues", "-p", rabbitmqtest.Vhost, "name", "effective_policy_definition", "--formatter", "json")
	var queues []struct {
		Name       string         `json:"name"`
		Definition map[string]any `json:"effective_policy_definition"`
	}
	if err := json.Unmarshal([]byte(out), &queues); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	const week = 7 * 24 * 3600 * 1000.0
	want := map[string]map[string]any{}
	for consumer, dead := range map[string]string{queue: deadLetter, orderQueue: orderDeadLetter} {
		want[consumer] = map[string]any{"dead-letter-exchange": "labflow.dead-letter", "dead-letter-routing-key": consumer, "dead-letter-strategy": "at-least-once",
			"overflow": "reject-publish", "max-length": 100000.0, "delivery-limit": 5.0, "message-ttl": week}
		want[dead] = map[string]any{"overflow": "reject-publish", "max-length": 100000.0, "message-ttl": week}
	}
	// order-api's queue alone has RabbitMQ's delayed retry: an event that
	// arrives before its order failed waits there, 1 to 5 minutes at a time.
	want[orderQueue]["delayed-retry-type"] = "failed"
	want[orderQueue]["delayed-retry-min"] = 60000.0
	want[orderQueue]["delayed-retry-max"] = 300000.0
	got := map[string]map[string]any{}
	for _, q := range queues {
		got[q.Name] = q.Definition
		if !reflect.DeepEqual(q.Definition, want[q.Name]) {
			t.Errorf("%s policy = %v, want %v", q.Name, q.Definition, want[q.Name])
		}
		delete(want, q.Name)
	}
	if len(want) > 0 {
		t.Errorf("queues missing: %v", want)
	}
	t.Run("LCO-12 the order-api queue redelivers a failed delivery 1 minute later, then 2, 3, 4 and 5, and dead-letters the sixth failure", func(t *testing.T) {
		p := got[orderQueue]
		// RabbitMQ waits the minimum times the delivery count, up to the maximum.
		if p["delayed-retry-type"] != "failed" || p["delayed-retry-min"] != 60000.0 || p["delayed-retry-max"] != 300000.0 ||
			p["delivery-limit"] != 5.0 || p["dead-letter-exchange"] != "labflow.dead-letter" || p["dead-letter-routing-key"] != orderQueue {
			t.Errorf("order-api policy = %v", p)
		}
	})
}

// A message its consumer keeps returning reaches the dead-letter queue once
// the delivery limit is spent, with its ID and the reason.
func TestDeliveryLimitDeadLettersTheMessage(t *testing.T) {
	p := newPublisher(t)
	if errs := p.Publish(t.Context(), messages(placed, 1, 1)); errs[0] != nil {
		t.Fatal(errs[0])
	}
	admin := rabbitmqtest.Admin(t)
	returned := 0
	for ; returned <= 10; returned++ {
		d, ok, err := admin.Get(queue, false)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		if err := d.Reject(true); err != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond) // let the queue apply the return
	}
	d := rabbitmqtest.Get(t, deadLetter)
	if returned != 6 || d.MessageId != "m0" || d.Headers["x-first-death-reason"] != "delivery_limit" {
		t.Errorf("after %d returns: %s, %v", returned, d.MessageId, d.Headers["x-first-death-reason"])
	}
}

// A producer may only publish: it cannot change the topology or read a
// queue, so it can neither silence nor receive another service's events (D70).
func TestProducerCannotChangeTheTopologyOrRead(t *testing.T) {
	for _, producer := range []string{"order-api", "payment-api"} {
		t.Run(producer, func(t *testing.T) { producerCannotChangeTheTopologyOrRead(t, producer) })
	}
}

func producerCannotChangeTheTopologyOrRead(t *testing.T, producer string) {
	conn, err := amqp.Dial(rabbitmqtest.URL(t, producer))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	for name, op := range map[string]func(ch *amqp.Channel) error{
		"declare a queue": func(ch *amqp.Channel) error {
			_, err := ch.QueueDeclare("stolen", true, false, false, false, amqp.Table{"x-queue-type": "quorum"})
			return err
		},
		"bind a queue":   func(ch *amqp.Channel) error { return ch.QueueBind(queue, "labflow.#", rabbitmq.Exchange, false, nil) },
		"unbind a queue": func(ch *amqp.Channel) error { return ch.QueueUnbind(queue, placed, rabbitmq.Exchange, nil) },
		"delete a queue": func(ch *amqp.Channel) error { _, err := ch.QueueDelete(queue, false, false, false); return err },
		"purge a queue":  func(ch *amqp.Channel) error { _, err := ch.QueuePurge(queue, false); return err },
		"read a queue":   func(ch *amqp.Channel) error { _, _, err := ch.Get(queue, false); return err },
		"declare an exchange": func(ch *amqp.Channel) error {
			return ch.ExchangeDeclare("stolen", "fanout", true, false, false, false, nil)
		},
		"delete the exchange": func(ch *amqp.Channel) error { return ch.ExchangeDelete(rabbitmq.Exchange, false, false) },
	} {
		t.Run(name, func(t *testing.T) {
			ch, err := conn.Channel()
			if err != nil {
				t.Fatal(err)
			}
			if err := op(ch); err == nil || !strings.Contains(err.Error(), "ACCESS_REFUSED") {
				t.Errorf("error = %v, want ACCESS_REFUSED", err)
			}
		})
	}
}

func TestURLFromEnv(t *testing.T) {
	secret := filepath.Join(t.TempDir(), "pw")
	if err := os.WriteFile(secret, []byte("s3cret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	const url = "amqp://order-api@rabbitmq:5672/labflow"
	for _, tc := range []struct {
		name, broker, url, want, wantErr string
	}{
		{name: "password from the file", broker: "rabbitmq", url: url, want: "amqp://order-api:s3cret@rabbitmq:5672/labflow"},
		{name: "broker missing", url: url, wantErr: "BROKER"},
		{name: "another broker", broker: "kafka", url: url, wantErr: `BROKER must be rabbitmq, got "kafka"`},
		{name: "url missing", broker: "rabbitmq", wantErr: "RABBITMQ_URL"},
		{name: "password in the url", broker: "rabbitmq", url: "amqp://order-api:0ldPass@rabbitmq/labflow", wantErr: "RABBITMQ_URL must not carry a password"},
		{name: "password in the query", broker: "rabbitmq", url: "amqp://order-api@rabbitmq/labflow?password=0ldPass", wantErr: "RABBITMQ_URL must not carry a password"},
		{name: "no user", broker: "rabbitmq", url: "amqp://rabbitmq/labflow", wantErr: "RABBITMQ_URL must be"},
		{name: "not an amqp url", broker: "rabbitmq", url: "http://order-api@rabbitmq", wantErr: "RABBITMQ_URL must be"},
		{name: "port out of range", broker: "rabbitmq", url: "amqp://order-api@rabbitmq:70000/labflow", wantErr: "RABBITMQ_URL must be"},
		{name: "no host", broker: "rabbitmq", url: "amqp:rabbitmq", wantErr: "RABBITMQ_URL must be"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("BROKER", tc.broker)
			t.Setenv("RABBITMQ_URL", tc.url)
			t.Setenv("RABBITMQ_PASSWORD_FILE", secret)
			env := config.FromEnviron()
			got := rabbitmq.URLFromEnv(env)
			err := env.Err()
			if tc.wantErr == "" {
				if err != nil || got != tc.want {
					t.Errorf("URLFromEnv = %q, %v; want %q", got, err, tc.want)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want %q", err, tc.wantErr)
			}
			if strings.Contains(err.Error(), "s3cret") || strings.Contains(err.Error(), "0ldPass") {
				t.Errorf("error repeats a password: %v", err)
			}
		})
	}
}
