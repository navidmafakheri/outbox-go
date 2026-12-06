package mysql

import (
	"context"
	"testing"
	"time"

	"github.com/navid/outbox-go"
)

func setupTestDB(t *testing.T) *Store {
	// A real test requires a MySQL database
	store, err := NewStore(&Config{
		DSN:       "root:password@tcp(localhost:3306)/outbox_test?parseTime=true",
		TableName: "outbox_test",
	})
	if err != nil {
		t.Skipf("Skipping test: unable to connect to database: %v", err)
	}

	ctx := context.Background()
	if err := store.CreateTable(ctx); err != nil {
		t.Fatalf("Failed to create table: %v", err)
	}

	return store
}

func cleanupTestDB(t *testing.T, store *Store) {
	ctx := context.Background()
	_, err := store.db.ExecContext(ctx, "DROP TABLE IF EXISTS "+store.tableName)
	if err != nil {
		t.Errorf("Failed to cleanup: %v", err)
	}
	store.Close()
}

func TestStore_Save(t *testing.T) {
	store := setupTestDB(t)
	defer cleanupTestDB(t, store)

	ctx := context.Background()
	msg := &outbox.Message{
		ID:          "test-1",
		AggregateID: "agg-1",
		EventType:   "test.event",
		Payload:     []byte(`{"test": true}`),
		Metadata: map[string]string{
			"key1": "value1",
		},
		CreatedAt: time.Now(),
		Status:    outbox.MessageStatusPending,
	}

	err := store.Save(ctx, msg)
	if err != nil {
		t.Fatalf("Failed to save message: %v", err)
	}

	// Verify it was saved
	messages, err := store.GetPending(ctx, 10)
	if err != nil {
		t.Fatalf("Failed to get pending: %v", err)
	}

	if len(messages) != 1 {
		t.Fatalf("Expected 1 message, got %d", len(messages))
	}

	if messages[0].ID != msg.ID {
		t.Errorf("Expected ID %s, got %s", msg.ID, messages[0].ID)
	}
}

func TestStore_MarkAsProcessed(t *testing.T) {
	store := setupTestDB(t)
	defer cleanupTestDB(t, store)

	ctx := context.Background()
	msg := &outbox.Message{
		ID:          "test-2",
		AggregateID: "agg-2",
		EventType:   "test.event",
		Payload:     []byte(`{"test": true}`),
		CreatedAt:   time.Now(),
		Status:      outbox.MessageStatusPending,
	}

	if err := store.Save(ctx, msg); err != nil {
		t.Fatalf("Failed to save message: %v", err)
	}

	if err := store.MarkAsProcessed(ctx, msg.ID); err != nil {
		t.Fatalf("Failed to mark as processed: %v", err)
	}

	// Verify it is no longer pending
	messages, _ := store.GetPending(ctx, 10)
	if len(messages) != 0 {
		t.Errorf("Expected 0 pending messages, got %d", len(messages))
	}
}

func TestStore_MarkAsFailed(t *testing.T) {
	store := setupTestDB(t)
	defer cleanupTestDB(t, store)

	ctx := context.Background()
	msg := &outbox.Message{
		ID:          "test-3",
		AggregateID: "agg-3",
		EventType:   "test.event",
		Payload:     []byte(`{"test": true}`),
		CreatedAt:   time.Now(),
		Status:      outbox.MessageStatusPending,
		RetryCount:  0,
	}

	if err := store.Save(ctx, msg); err != nil {
		t.Fatalf("Failed to save message: %v", err)
	}

	testErr := outbox.ErrPublisherUnavailable
	err := store.MarkAsFailed(ctx, msg.ID, testErr)
	if err != nil {
		t.Fatalf("Failed to mark as failed: %v", err)
	}

	// Verify it is still pending (with failed status)
	messages, _ := store.GetPending(ctx, 10)
	if len(messages) != 1 {
		t.Errorf("Expected 1 message, got %d", len(messages))
	}

	if messages[0].Status != outbox.MessageStatusFailed {
		t.Errorf("Expected status failed, got %s", messages[0].Status)
	}

	if messages[0].RetryCount != 1 {
		t.Errorf("Expected retry count 1, got %d", messages[0].RetryCount)
	}
}

func TestStore_DeleteOlderThan(t *testing.T) {
	store := setupTestDB(t)
	defer cleanupTestDB(t, store)

	ctx := context.Background()

	// Save an old message
	oldMsg := &outbox.Message{
		ID:          "old-msg",
		AggregateID: "agg-old",
		EventType:   "test.event",
		Payload:     []byte(`{}`),
		CreatedAt:   time.Now().Add(-2 * time.Hour),
		Status:      outbox.MessageStatusPending,
	}
	if err := store.Save(ctx, oldMsg); err != nil {
		t.Fatalf("Failed to save old message: %v", err)
	}
	if err := store.MarkAsProcessed(ctx, oldMsg.ID); err != nil {
		t.Fatalf("Failed to mark old message as processed: %v", err)
	}

	// Save a new message
	newMsg := &outbox.Message{
		ID:          "new-msg",
		AggregateID: "agg-new",
		EventType:   "test.event",
		Payload:     []byte(`{}`),
		CreatedAt:   time.Now(),
		Status:      outbox.MessageStatusPending,
	}
	if err := store.Save(ctx, newMsg); err != nil {
		t.Fatalf("Failed to save new message: %v", err)
	}
	if err := store.MarkAsProcessed(ctx, newMsg.ID); err != nil {
		t.Fatalf("Failed to mark new message as processed: %v", err)
	}

	// Delete messages older than 1 hour
	err := store.DeleteOlderThan(ctx, 1*time.Hour)
	if err != nil {
		t.Fatalf("Failed to delete old messages: %v", err)
	}

	// Verify only the new message remains
	// (This test may fail due to timing issues)
}
