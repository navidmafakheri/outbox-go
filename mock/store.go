package mock

import (
	"context"
	"sync"
	"time"

	"github.com/navid/outbox-go"
)

// Store is a mock implementation of the Store interface for testing
type Store struct {
	mu       sync.RWMutex
	messages map[string]*outbox.Message
}

// NewStore creates a new mock store
func NewStore() *Store {
	return &Store{
		messages: make(map[string]*outbox.Message),
	}
}

func (s *Store) Save(ctx context.Context, msg *outbox.Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	msgCopy := *msg
	s.messages[msg.ID] = &msgCopy
	return nil
}

func (s *Store) SaveInTx(ctx context.Context, tx interface{}, msg *outbox.Message) error {
	// The mock ignores the transaction
	return s.Save(ctx, msg)
}

func (s *Store) GetPending(ctx context.Context, limit int) ([]*outbox.Message, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var all []*outbox.Message
	now := time.Now()
	for _, msg := range s.messages {
		// Check if message is pending or failed, and if scheduled, check if it's time to process
		if msg.Status == outbox.MessageStatusPending || msg.Status == outbox.MessageStatusFailed {
			// Skip if scheduled for future
			if msg.ScheduledAt != nil && msg.ScheduledAt.After(now) {
				continue
			}
			msgCopy := *msg
			all = append(all, &msgCopy)
		}
	}

	// Sort by created_at to match MySQL behavior
	// (pending messages should be processed in order)
	for i := 0; i < len(all)-1; i++ {
		for j := i + 1; j < len(all); j++ {
			if all[j].CreatedAt.Before(all[i].CreatedAt) {
				all[i], all[j] = all[j], all[i]
			}
		}
	}

	// Limit results
	if len(all) > limit {
		all = all[:limit]
	}

	return all, nil
}

func (s *Store) MarkAsProcessing(ctx context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if msg, ok := s.messages[id]; ok {
		msg.Status = outbox.MessageStatusProcessing
		return nil
	}
	return outbox.ErrMessageNotFound
}

func (s *Store) MarkAsProcessed(ctx context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if msg, ok := s.messages[id]; ok {
		msg.Status = outbox.MessageStatusProcessed
		now := time.Now()
		msg.ProcessedAt = &now
		return nil
	}
	return outbox.ErrMessageNotFound
}

func (s *Store) MarkAsFailed(ctx context.Context, id string, err error) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if msg, ok := s.messages[id]; ok {
		msg.Status = outbox.MessageStatusFailed
		msg.RetryCount++
		if err != nil {
			msg.LastError = err.Error()
		}
		return nil
	}
	return outbox.ErrMessageNotFound
}

func (s *Store) Delete(ctx context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.messages, id)
	return nil
}

func (s *Store) DeleteOlderThan(ctx context.Context, duration time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	cutoff := time.Now().Add(-duration)
	for id, msg := range s.messages {
		if msg.Status == outbox.MessageStatusProcessed &&
			msg.ProcessedAt != nil &&
			msg.ProcessedAt.Before(cutoff) {
			delete(s.messages, id)
		}
	}
	return nil
}

func (s *Store) Close() error {
	return nil
}

// GetAll returns all messages (helper for testing)
func (s *Store) GetAll() []*outbox.Message {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var all []*outbox.Message
	for _, msg := range s.messages {
		msgCopy := *msg
		all = append(all, &msgCopy)
	}
	return all
}
