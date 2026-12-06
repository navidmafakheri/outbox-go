package publisher

import (
	"context"

	"github.com/navidmafakheri/outbox-go"
)

// Publisher is the interface for publishing messages to a message broker
type Publisher interface {
	// Publish publishes a message to the broker
	Publish(ctx context.Context, msg *outbox.Message) error

	// Close closes the publisher connection
	Close() error
}
