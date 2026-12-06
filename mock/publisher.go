package mock

import (
	"context"
	"sync"

	"github.com/navidmafakheri/outbox-go"
)

// Publisher is a mock implementation of the Publisher interface for testing
type Publisher struct {
	mu              sync.RWMutex
	published       []*outbox.Message
	shouldFail      bool
	publishCallback func(*outbox.Message) error
}

// NewPublisher creates a new mock publisher
func NewPublisher() *Publisher {
	return &Publisher{
		published: make([]*outbox.Message, 0),
	}
}

// SetShouldFail sets whether the publisher should fail
func (p *Publisher) SetShouldFail(shouldFail bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.shouldFail = shouldFail
}

// SetPublishCallback sets a callback function to be called on publish
func (p *Publisher) SetPublishCallback(callback func(*outbox.Message) error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.publishCallback = callback
}

func (p *Publisher) Publish(ctx context.Context, msg *outbox.Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.shouldFail {
		return outbox.ErrPublisherUnavailable
	}

	if p.publishCallback != nil {
		if err := p.publishCallback(msg); err != nil {
			return err
		}
	}

	msgCopy := *msg
	p.published = append(p.published, &msgCopy)
	return nil
}

func (p *Publisher) Close() error {
	return nil
}

// GetPublished returns all published messages (helper for testing)
func (p *Publisher) GetPublished() []*outbox.Message {
	p.mu.RLock()
	defer p.mu.RUnlock()

	result := make([]*outbox.Message, len(p.published))
	copy(result, p.published)
	return result
}

// Reset clears all published messages
func (p *Publisher) Reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.published = make([]*outbox.Message, 0)
}
