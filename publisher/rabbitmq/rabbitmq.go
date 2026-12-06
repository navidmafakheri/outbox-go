package rabbitmq

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/navid/outbox-go"
	amqp "github.com/rabbitmq/amqp091-go"
)

// Publisher is a RabbitMQ implementation of the message publisher
type Publisher struct {
	conn         *amqp.Connection
	channel      *amqp.Channel
	exchange     string
	exchangeType string
	routingKey   string
}

// Config holds the RabbitMQ publisher configuration
type Config struct {
	URL          string
	Exchange     string
	ExchangeType string
	RoutingKey   string
	Durable      bool
}

// NewPublisher creates a new RabbitMQ publisher
func NewPublisher(cfg *Config) (*Publisher, error) {
	conn, err := amqp.Dial(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to RabbitMQ: %w", err)
	}

	channel, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("failed to open channel: %w", err)
	}

	// Declare exchange
	exchangeType := cfg.ExchangeType
	if exchangeType == "" {
		exchangeType = "topic"
	}

	err = channel.ExchangeDeclare(
		cfg.Exchange,
		exchangeType,
		cfg.Durable,
		false, // auto-deleted
		false, // internal
		false, // no-wait
		nil,   // arguments
	)
	if err != nil {
		channel.Close()
		conn.Close()
		return nil, fmt.Errorf("failed to declare exchange: %w", err)
	}

	return &Publisher{
		conn:         conn,
		channel:      channel,
		exchange:     cfg.Exchange,
		exchangeType: exchangeType,
		routingKey:   cfg.RoutingKey,
	}, nil
}

// Publish publishes a message to RabbitMQ
func (p *Publisher) Publish(ctx context.Context, msg *outbox.Message) error {
	// Determine routing key
	routingKey := p.routingKey
	if routingKey == "" {
		routingKey = msg.EventType
	}

	// Add metadata as headers
	headers := make(amqp.Table)
	if msg.Metadata != nil {
		for k, v := range msg.Metadata {
			headers[k] = v
		}
	}
	headers["x-aggregate-id"] = msg.AggregateID
	headers["x-event-type"] = msg.EventType
	headers["x-message-id"] = msg.ID

	// Publish message
	err := p.channel.PublishWithContext(
		ctx,
		p.exchange,
		routingKey,
		false, // mandatory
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

	return nil
}

// Close closes the publisher connection
func (p *Publisher) Close() error {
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
