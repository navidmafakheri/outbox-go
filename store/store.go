package store

import (
	"context"
	"time"

	"github.com/navidmafakheri/outbox-go"
)

// Store is the interface for storing and retrieving outbox messages
type Store interface {
	// Save stores a new message in the outbox
	Save(ctx context.Context, msg *outbox.Message) error

	// SaveInTx stores a new message within an existing transaction
	SaveInTx(ctx context.Context, tx interface{}, msg *outbox.Message) error

	// GetPending retrieves pending messages with limit
	GetPending(ctx context.Context, limit int) ([]*outbox.Message, error)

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
