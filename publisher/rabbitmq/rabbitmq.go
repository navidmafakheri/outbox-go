package rabbitmq

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/navidmafakheri/outbox-go"
	amqp "github.com/rabbitmq/amqp091-go"
)

// Publisher is a RabbitMQ implementation of the message publisher.
//
// Publishing uses publisher confirms: Publish returns nil only after the
// broker has acknowledged the message. With mandatory delivery, a message
// that cannot be routed to any queue is returned by the broker and Publish
// reports an error, so the outbox keeps the message for retry instead of
// silently dropping it.
//
// Publish is safe for concurrent use: the channel is guarded by a mutex and
// confirms are matched to deliveries via a channel number.
type Publisher struct {
	cfg *Config

	mu       sync.Mutex
	conn     *amqp.Connection
	channel  *amqp.Channel
	confirms chan amqp.Confirmation
	returns  chan amqp.Return
}

// Config holds the RabbitMQ publisher configuration
type Config struct {
	URL          string
	Exchange     string
	ExchangeType string
	RoutingKey   string
	Durable      bool
}

// NewPublisher creates a new RabbitMQ publisher and connects.
func NewPublisher(cfg *Config) (*Publisher, error) {
	p := &Publisher{cfg: cfg}
	if err := p.connect(); err != nil {
		return nil, err
	}
	return p, nil
}

// connect (re)establishes the connection, channel, confirms, and exchange.
func (p *Publisher) connect() error {
	conn, err := amqp.Dial(p.cfg.URL)
	if err != nil {
		return fmt.Errorf("failed to connect to RabbitMQ: %w", err)
	}

	channel, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return fmt.Errorf("failed to open channel: %w", err)
	}

	if err := channel.Confirm(false); err != nil {
		_ = channel.Close()
		_ = conn.Close()
		return fmt.Errorf("failed to enable publisher confirms: %w", err)
	}

	exchangeType := p.cfg.ExchangeType
	if exchangeType == "" {
		exchangeType = "topic"
	}
	if err := channel.ExchangeDeclare(
		p.cfg.Exchange,
		exchangeType,
		p.cfg.Durable,
		false, // auto-deleted
		false, // internal
		false, // no-wait
		nil,
	); err != nil {
		_ = channel.Close()
		_ = conn.Close()
		return fmt.Errorf("failed to declare exchange: %w", err)
	}

	p.mu.Lock()
	p.conn = conn
	p.channel = channel
	p.confirms = channel.NotifyPublish(make(chan amqp.Confirmation, 1))
	p.returns = channel.NotifyReturn(make(chan amqp.Return, 1))
	p.mu.Unlock()
	return nil
}

// Publish publishes a message to RabbitMQ and waits for the broker's
// confirmation. It returns an error if the broker nacks, the message is
// returned as unroutable, or the connection drops (after one reconnect
// attempt).
func (p *Publisher) Publish(ctx context.Context, msg *outbox.Message) error {
	if err := p.publishOnce(ctx, msg); err != nil {
		// One reconnect attempt for connection-level failures.
		if reconnectErr := p.reconnect(); reconnectErr != nil {
			return fmt.Errorf("publish failed (%v) and reconnect failed: %w", err, reconnectErr)
		}
		return p.publishOnce(ctx, msg)
	}
	return nil
}

func (p *Publisher) publishOnce(ctx context.Context, msg *outbox.Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	routingKey := p.cfg.RoutingKey
	if routingKey == "" {
		routingKey = msg.EventType
	}

	headers := make(amqp.Table)
	for k, v := range msg.Metadata {
		headers[k] = v
	}
	headers["x-aggregate-id"] = msg.AggregateID
	headers["x-event-type"] = msg.EventType
	headers["x-message-id"] = msg.ID

	// Drain any stale confirm/return from a previous delivery before publishing.
	p.drainSignals()

	err := p.channel.PublishWithContext(
		ctx,
		p.cfg.Exchange,
		routingKey,
		true,  // mandatory: broker returns the message if unroutable
		false, // immediate
		amqp.Publishing{
			ContentType:  "application/json",
			Body:         msg.Payload,
			Headers:      headers,
			DeliveryMode: amqp.Persistent,
			MessageId:    msg.ID,
			Timestamp:    msg.CreatedAt,
		},
	)
	if err != nil {
		return fmt.Errorf("failed to publish message: %w", err)
	}

	// Wait for the broker's outcome: a return (unroutable) or a confirm.
	return p.awaitOutcome(ctx, msg.ID)
}

// awaitOutcome blocks until the broker returns the message (unroutable) or
// confirms/nacks it, or the context/timeout fires.
func (p *Publisher) awaitOutcome(ctx context.Context, msgID string) error {
	timer := time.NewTimer(30 * time.Second)
	defer timer.Stop()

	for {
		select {
		case ret := <-p.returns:
			if ret.MessageId == msgID {
				return fmt.Errorf("message %s returned by broker as unroutable (exchange %q routing key %q): reply %d %s",
					msgID, ret.Exchange, ret.RoutingKey, ret.ReplyCode, ret.ReplyText)
			}
			// A return for a different message shouldn't happen (one
			// outstanding publish at a time under the mutex), but keep waiting.
		case confirm := <-p.confirms:
			if !confirm.Ack {
				return fmt.Errorf("message %s nacked by broker", msgID)
			}
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return fmt.Errorf("timed out waiting for broker confirmation of message %s", msgID)
		}
	}
}

// drainSignals removes any buffered confirm/return so the next awaitOutcome
// only observes the outcome of the message just published.
func (p *Publisher) drainSignals() {
	select {
	case <-p.confirms:
	default:
	}
	select {
	case <-p.returns:
	default:
	}
}

// reconnect closes the current connection and dials again.
func (p *Publisher) reconnect() error {
	p.mu.Lock()
	if p.channel != nil {
		_ = p.channel.Close()
	}
	if p.conn != nil {
		_ = p.conn.Close()
	}
	p.channel = nil
	p.conn = nil
	p.mu.Unlock()
	return p.connect()
}

// Close closes the publisher connection
func (p *Publisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.channel != nil {
		if err := p.channel.Close(); err != nil {
			return err
		}
	}
	if p.conn != nil {
		return p.conn.Close()
	}
	return nil
}

// PublishJSON is a helper method to publish a JSON message
func (p *Publisher) PublishJSON(ctx context.Context, msg *outbox.Message, data interface{}) error {
	payload, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("failed to marshal payload: %w", err)
	}
	msg.Payload = payload
	return p.Publish(ctx, msg)
}
