package outbox

import (
	"context"
	"time"
)

// Message represents an outbox message
type Message struct {
	ID          string
	AggregateID string
	EventType   string
	Payload     []byte
	Metadata    map[string]string
	CreatedAt   time.Time
	ProcessedAt *time.Time
	ScheduledAt *time.Time
	Status      MessageStatus
	RetryCount  int
	LastError   string
}

// MessageStatus represents the status of a message
type MessageStatus string

const (
	MessageStatusPending    MessageStatus = "pending"
	MessageStatusProcessing MessageStatus = "processing"
	MessageStatusProcessed  MessageStatus = "processed"
	MessageStatusFailed     MessageStatus = "failed"
)

// Store is the interface for storing and retrieving outbox messages
type Store interface {
	// Save stores a new message in the outbox
	Save(ctx context.Context, msg *Message) error

	// SaveInTx stores a new message within an existing transaction
	SaveInTx(ctx context.Context, tx interface{}, msg *Message) error

	// GetPending retrieves pending messages with limit
	GetPending(ctx context.Context, limit int) ([]*Message, error)

	// MarkAsProcessing marks a message as being processed
	MarkAsProcessing(ctx context.Context, id string) error

	// MarkAsProcessed marks a message as successfully processed
	MarkAsProcessed(ctx context.Context, id string) error

	// MarkAsFailed marks a message as failed with error details
	MarkAsFailed(ctx context.Context, id string, err error) error

	// Delete removes a processed message from the store
	Delete(ctx context.Context, id string) error

	// DeleteOlderThan removes processed messages older than the given duration
	DeleteOlderThan(ctx context.Context, duration time.Duration) error

	// Close closes the store connection
	Close() error
}

// Publisher is the interface for publishing messages to a message broker
type Publisher interface {
	// Publish publishes a message to the broker
	Publish(ctx context.Context, msg *Message) error

	// Close closes the publisher connection
	Close() error
}

// OutboxService is the main service for managing outbox messages
type OutboxService struct {
	store     Store
	publisher Publisher
}

// NewOutboxService creates a new outbox service
func NewOutboxService(store Store, publisher Publisher) *OutboxService {
	return &OutboxService{
		store:     store,
		publisher: publisher,
	}
}

// Save saves a message to the outbox
func (s *OutboxService) Save(ctx context.Context, msg *Message) error {
	if msg.ID == "" {
		msg.ID = generateID()
	}
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = time.Now()
	}
	if msg.Status == "" {
		msg.Status = MessageStatusPending
	}
	return s.store.Save(ctx, msg)
}

// SaveInTx saves a message to the outbox within a transaction
func (s *OutboxService) SaveInTx(ctx context.Context, tx interface{}, msg *Message) error {
	if msg.ID == "" {
		msg.ID = generateID()
	}
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = time.Now()
	}
	if msg.Status == "" {
		msg.Status = MessageStatusPending
	}
	return s.store.SaveInTx(ctx, tx, msg)
}

// Close closes the service connections
func (s *OutboxService) Close() error {
	if err := s.publisher.Close(); err != nil {
		return err
	}
	return s.store.Close()
}

// Metrics interface for tracking outbox operations
type Metrics interface {
	RecordProcessed(workerID int)
	RecordFailed(workerID int, err error)
	RecordPublished()
	RecordBacklog(count int)
	RecordRetry()
}

// NopMetrics is a no-op metrics implementation
type NopMetrics struct{}

func (n *NopMetrics) RecordProcessed(workerID int)         {}
func (n *NopMetrics) RecordFailed(workerID int, err error) {}
func (n *NopMetrics) RecordPublished()                     {}
func (n *NopMetrics) RecordBacklog(count int)              {}
func (n *NopMetrics) RecordRetry()                         {}
