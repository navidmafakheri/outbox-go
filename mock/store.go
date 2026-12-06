package mock

import (
	"context"
	"database/sql"
	"sort"
	"sync"
	"time"

	"github.com/navidmafakheri/outbox-go"
)

// Store is a mock implementation of the Store interface for testing.
// It mirrors the MySQL store's claim semantics: a message is returned to
// exactly one claim token until the claim is completed, failed, or expires.
type Store struct {
	mu       sync.RWMutex
	messages map[string]*outbox.Message
	tokens   map[string]string // message ID -> claim token
}

// NewStore creates a new mock store
func NewStore() *Store {
	return &Store{
		messages: make(map[string]*outbox.Message),
		tokens:   make(map[string]string),
	}
}

func (s *Store) Save(ctx context.Context, msg *outbox.Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	msgCopy := *msg
	s.messages[msg.ID] = &msgCopy
	return nil
}

func (s *Store) SaveInTx(ctx context.Context, tx *sql.Tx, msg *outbox.Message) error {
	if tx == nil {
		return outbox.ErrTransactionRequired
	}
	// The mock has no real transaction; it only checks one was provided.
	return s.Save(ctx, msg)
}

func (s *Store) ClaimBatch(ctx context.Context, token string, limit int, lease time.Duration) ([]*outbox.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	var due []*outbox.Message
	for id, msg := range s.messages {
		switch msg.Status {
		case outbox.MessageStatusPending, outbox.MessageStatusFailed:
			if msg.AvailableAt.After(now) {
				continue
			}
		case outbox.MessageStatusProcessing:
			if msg.ClaimedAt == nil || now.Sub(*msg.ClaimedAt) < lease {
				continue // claim still held
			}
		default:
			continue // processed, dead
		}
		msg.Status = outbox.MessageStatusProcessing
		msg.ClaimedAt = &now
		s.tokens[id] = token
		due = append(due, msg)
	}

	sort.Slice(due, func(i, j int) bool {
		if due[i].CreatedAt.Equal(due[j].CreatedAt) {
			return due[i].ID < due[j].ID
		}
		return due[i].CreatedAt.Before(due[j].CreatedAt)
	})
	if len(due) > limit {
		// Un-claim the overflow: with a real store they were never claimed.
		for _, msg := range due[limit:] {
			msg.Status = outbox.MessageStatusPending
			msg.ClaimedAt = nil
			delete(s.tokens, msg.ID)
		}
		due = due[:limit]
	}

	result := make([]*outbox.Message, len(due))
	for i, msg := range due {
		msgCopy := *msg
		result[i] = &msgCopy
	}
	return result, nil
}

func (s *Store) Complete(ctx context.Context, id, token string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	msg, ok := s.messages[id]
	if !ok || msg.Status != outbox.MessageStatusProcessing || s.tokens[id] != token {
		return outbox.ErrClaimLost
	}
	msg.Status = outbox.MessageStatusProcessed
	now := time.Now()
	msg.ProcessedAt = &now
	msg.ClaimedAt = nil
	delete(s.tokens, id)
	return nil
}

func (s *Store) Fail(ctx context.Context, id, token string, cause error, retryAt time.Time, dead bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	msg, ok := s.messages[id]
	if !ok || msg.Status != outbox.MessageStatusProcessing || s.tokens[id] != token {
		return outbox.ErrClaimLost
	}
	if dead {
		msg.Status = outbox.MessageStatusDead
	} else {
		msg.Status = outbox.MessageStatusFailed
	}
	msg.RetryCount++
	if cause != nil {
		msg.LastError = cause.Error()
	}
	msg.AvailableAt = retryAt
	msg.ClaimedAt = nil
	delete(s.tokens, id)
	return nil
}

func (s *Store) Replay(ctx context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	msg, ok := s.messages[id]
	if !ok || msg.Status != outbox.MessageStatusDead {
		return outbox.ErrMessageNotFound
	}
	msg.Status = outbox.MessageStatusPending
	msg.AvailableAt = time.Now()
	return nil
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

// Backlog reports claimable messages (pending or failed past available_at).
func (s *Store) Backlog(ctx context.Context) (int, time.Duration, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	now := time.Now()
	pending := 0
	var oldest time.Duration
	for _, msg := range s.messages {
		if (msg.Status == outbox.MessageStatusPending || msg.Status == outbox.MessageStatusFailed) &&
			!msg.AvailableAt.After(now) {
			pending++
			if age := now.Sub(msg.CreatedAt); age > oldest {
				oldest = age
			}
		}
	}
	return pending, oldest, nil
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
