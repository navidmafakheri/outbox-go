package outbox

import (
	"context"
	"database/sql"
	"fmt"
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
	AvailableAt time.Time
	ClaimedAt   *time.Time
	ProcessedAt *time.Time
	Status      MessageStatus
	RetryCount  int
	LastError   string
}

// MessageStatus represents the status of a message
type MessageStatus string

const (
	// MessageStatusPending means the message is waiting to be claimed.
	MessageStatusPending MessageStatus = "pending"
	// MessageStatusProcessing means the message is claimed by a worker.
	MessageStatusProcessing MessageStatus = "processing"
	// MessageStatusFailed means the last publish attempt failed; the message
	// becomes claimable again once AvailableAt is reached.
	MessageStatusFailed MessageStatus = "failed"
	// MessageStatusProcessed means the message was published and confirmed.
	MessageStatusProcessed MessageStatus = "processed"
	// MessageStatusDead means the message exhausted its retries. It is never
	// claimed again unless Replay is called.
	MessageStatusDead MessageStatus = "dead"
)

// Store is the interface for storing and retrieving outbox messages
type Store interface {
	// Save stores a new message in the outbox
	Save(ctx context.Context, msg *Message) error

	// SaveInTx stores a new message within an existing transaction.
	// The message is committed or rolled back together with the caller's
	// business changes.
	SaveInTx(ctx context.Context, tx *sql.Tx, msg *Message) error

	// ClaimBatch atomically claims up to limit messages that are due
	// (pending, failed past their AvailableAt, or processing with a claim
	// older than lease) and returns exactly the rows claimed with this
	// token. Concurrent callers never receive the same message.
	ClaimBatch(ctx context.Context, token string, limit int, lease time.Duration) ([]*Message, error)

	// Complete marks a claimed message as processed. Returns
	// ErrClaimLost if the claim token no longer owns the message.
	Complete(ctx context.Context, id, token string) error

	// Fail records a failed publish attempt for a claimed message. The
	// message becomes claimable again at retryAt, or transitions to dead
	// when dead is true. Returns ErrClaimLost if the claim token no longer
	// owns the message.
	Fail(ctx context.Context, id, token string, cause error, retryAt time.Time, dead bool) error

	// Replay resets a dead message back to pending for another delivery
	// attempt. Returns ErrMessageNotFound if no dead message has this ID.
	Replay(ctx context.Context, id string) error

	// Delete removes a processed message from the store
	Delete(ctx context.Context, id string) error

	// DeleteOlderThan removes processed messages older than the given duration
	DeleteOlderThan(ctx context.Context, duration time.Duration) error

	// Backlog reports the number of claimable messages and the age of the
	// oldest one. Used for observability (pending gauge, oldest-pending-age).
	Backlog(ctx context.Context) (pending int, oldest time.Duration, err error)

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

// OutboxService is the write-side entry point for saving outbox messages.
type OutboxService struct {
	store Store
}

// NewOutboxService creates a new outbox service
func NewOutboxService(store Store) *OutboxService {
	return &OutboxService{store: store}
}

// Save saves a message to the outbox. The message must have an EventType and
// a non-empty Payload; otherwise ErrInvalidMessage is returned.
func (s *OutboxService) Save(ctx context.Context, msg *Message) error {
	if err := prepare(msg); err != nil {
		return err
	}
	return s.store.Save(ctx, msg)
}

// SaveInTx saves a message to the outbox within a transaction. The message
// must have an EventType and a non-empty Payload; otherwise
// ErrInvalidMessage is returned.
func (s *OutboxService) SaveInTx(ctx context.Context, tx *sql.Tx, msg *Message) error {
	if err := prepare(msg); err != nil {
		return err
	}
	return s.store.SaveInTx(ctx, tx, msg)
}

func prepare(msg *Message) error {
	if msg.EventType == "" {
		return fmt.Errorf("%w: EventType is required", ErrInvalidMessage)
	}
	if len(msg.Payload) == 0 {
		return fmt.Errorf("%w: Payload is required", ErrInvalidMessage)
	}
	if msg.ID == "" {
		msg.ID = generateID()
	}
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = time.Now()
	}
	if msg.AvailableAt.IsZero() {
		msg.AvailableAt = msg.CreatedAt
	}
	if msg.Status == "" {
		msg.Status = MessageStatusPending
	}
	return nil
}

// Metrics receives observability events from the processor. Implementations
// should be cheap and non-blocking. The set is intentionally small and free
// of high-cardinality labels (no message IDs, payloads, or error strings).
type Metrics interface {
	// MessagePublished is called once per broker-confirmed publish.
	MessagePublished()
	// MessageFailed is called once per failed publish attempt.
	MessageFailed()
	// MessageRetried is called when a failed message is scheduled for retry.
	MessageRetried()
	// MessageDeadLettered is called when a message exhausts its retries.
	MessageDeadLettered()
	// ClaimLost is called when a complete/fail update finds the claim no
	// longer held (the message was reclaimed elsewhere).
	ClaimLost()
	// ObserveBacklog reports the current claimable backlog and the age of
	// the oldest claimable message. Called once per poll.
	ObserveBacklog(pending int, oldest time.Duration)
}

// NopMetrics is a no-op metrics implementation
type NopMetrics struct{}

func (n *NopMetrics) MessagePublished()                                {}
func (n *NopMetrics) MessageFailed()                                   {}
func (n *NopMetrics) MessageRetried()                                  {}
func (n *NopMetrics) MessageDeadLettered()                             {}
func (n *NopMetrics) ClaimLost()                                       {}
func (n *NopMetrics) ObserveBacklog(pending int, oldest time.Duration) {}
