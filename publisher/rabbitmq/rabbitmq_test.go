//go:build integration

package rabbitmq

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/navidmafakheri/outbox-go"
	amqp "github.com/rabbitmq/amqp091-go"
)

// declareAndBind creates a queue bound to the publisher's exchange with the
// given routing key, using a throwaway connection.
func (p *Publisher) declareAndBind(t *testing.T, queue, routingKey string) error {
	t.Helper()
	conn, err := amqp.Dial(testURL())
	if err != nil {
		return err
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	if _, err := ch.QueueDeclare(queue, true, false, false, false, nil); err != nil {
		return err
	}
	return ch.QueueBind(queue, routingKey, p.cfg.Exchange, false, nil)
}

// drainOne reads a single message from the queue, returning nil if empty.
func (p *Publisher) drainOne(t *testing.T, queue string) *amqp.Delivery {
	t.Helper()
	conn, err := amqp.Dial(testURL())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("channel: %v", err)
	}
	defer ch.Close()
	deliveries, err := ch.Consume(queue, "", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume: %v", err)
	}
	select {
	case d := <-deliveries:
		return &d
	case <-time.After(2 * time.Second):
		return nil
	}
}

func testURL() string {
	if u := os.Getenv("RABBIT_URL"); u != "" {
		return u
	}
	return "amqp://guest:guest@localhost:5672/"
}

func newTestPublisher(t *testing.T, exchange string) *Publisher {
	t.Helper()
	pub, err := NewPublisher(&Config{
		URL:          testURL(),
		Exchange:     exchange,
		ExchangeType: "topic",
		Durable:      true,
	})
	if err != nil {
		t.Skipf("Skipping: cannot connect to RabbitMQ: %v", err)
	}
	t.Cleanup(func() { pub.Close() })
	return pub
}

func TestPublish_ConfirmedDelivery(t *testing.T) {
	pub := newTestPublisher(t, "test.confirmed")

	// Declare a queue bound to the exchange so the message is routable.
	if err := pub.declareAndBind(t, "test.confirmed.q", "test.event"); err != nil {
		t.Fatalf("bind failed: %v", err)
	}

	msg := &outbox.Message{
		ID:          "conf-1",
		AggregateID: "agg-1",
		EventType:   "test.event",
		Payload:     []byte(`{"ok":true}`),
		CreatedAt:   time.Now(),
	}
	if err := pub.Publish(context.Background(), msg); err != nil {
		t.Fatalf("Publish should succeed for routable message: %v", err)
	}

	// The message must actually be in the queue.
	got := pub.drainOne(t, "test.confirmed.q")
	if got == nil {
		t.Fatal("Expected message in queue, got none")
	}
	if string(got.Body) != `{"ok":true}` {
		t.Errorf("Unexpected body: %s", got.Body)
	}
}

func TestPublish_UnroutableReturnsError(t *testing.T) {
	// Exchange exists but no queue is bound: with mandatory publishing the
	// broker returns the message, and Publish must report an error rather
	// than silently dropping it.
	pub := newTestPublisher(t, "test.unroutable")

	msg := &outbox.Message{
		ID:          "unrout-1",
		AggregateID: "agg-1",
		EventType:   "no.binding.here",
		Payload:     []byte(`{}`),
		CreatedAt:   time.Now(),
	}
	err := pub.Publish(context.Background(), msg)
	if err == nil {
		t.Fatal("Expected error for unroutable message, got nil")
	}
}

func TestPublish_ConcurrentSafe(t *testing.T) {
	pub := newTestPublisher(t, "test.concurrent")
	if err := pub.declareAndBind(t, "test.concurrent.q", "test.event"); err != nil {
		t.Fatalf("bind failed: %v", err)
	}

	const n = 50
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		go func(i int) {
			msg := &outbox.Message{
				ID:        outboxID(i),
				EventType: "test.event",
				Payload:   []byte(`{}`),
				CreatedAt: time.Now(),
			}
			errs <- pub.Publish(context.Background(), msg)
		}(i)
	}
	for i := 0; i < n; i++ {
		if err := <-errs; err != nil {
			t.Errorf("Concurrent publish failed: %v", err)
		}
	}
}

func TestPublish_ReconnectAfterConnectionLoss(t *testing.T) {
	pub := newTestPublisher(t, "test.reconnect")
	if err := pub.declareAndBind(t, "test.reconnect.q", "test.event"); err != nil {
		t.Fatalf("bind failed: %v", err)
	}

	msg := &outbox.Message{
		ID: "recon-1", EventType: "test.event", Payload: []byte(`{}`), CreatedAt: time.Now(),
	}
	if err := pub.Publish(context.Background(), msg); err != nil {
		t.Fatalf("initial publish failed: %v", err)
	}

	// Sever the connection underneath the publisher.
	pub.mu.Lock()
	if pub.conn != nil {
		pub.conn.Close()
	}
	pub.mu.Unlock()

	// The next publish should reconnect and succeed.
	msg2 := &outbox.Message{
		ID: "recon-2", EventType: "test.event", Payload: []byte(`{}`), CreatedAt: time.Now(),
	}
	if err := pub.Publish(context.Background(), msg2); err != nil {
		t.Fatalf("publish after connection loss should reconnect and succeed: %v", err)
	}
}

func outboxID(i int) string {
	return string(rune('a'+i%26)) + string(rune('0'+i/26)) + "-pub"
}
