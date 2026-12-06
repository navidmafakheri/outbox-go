package outbox_test

import (
	"context"
	"testing"
	"time"

	outbox "github.com/navid/outbox-go"
	"github.com/navid/outbox-go/mock"
	"github.com/navid/outbox-go/processor"
)

func TestOutboxService_Save(t *testing.T) {
	store := mock.NewStore()
	publisher := mock.NewPublisher()
	service := outbox.NewOutboxService(store, publisher)

	ctx := context.Background()
	msg := &outbox.Message{
		AggregateID: "test-agg",
		EventType:   "test.event",
		Payload:     []byte(`{"test": true}`),
	}

	err := service.Save(ctx, msg)
	if err != nil {
		t.Fatalf("Failed to save message: %v", err)
	}

	if msg.ID == "" {
		t.Error("Message ID should be generated")
	}

	if msg.Status != outbox.MessageStatusPending {
		t.Errorf("Expected status pending, got %s", msg.Status)
	}

	all := store.GetAll()
	if len(all) != 1 {
		t.Errorf("Expected 1 message in store, got %d", len(all))
	}
}

func TestProcessor_ProcessMessage(t *testing.T) {
	store := mock.NewStore()
	publisher := mock.NewPublisher()

	// Save a message
	msg := &outbox.Message{
		ID:          "test-1",
		AggregateID: "agg-1",
		EventType:   "test.event",
		Payload:     []byte(`{"test": true}`),
		Status:      outbox.MessageStatusPending,
		CreatedAt:   time.Now(),
	}
	_ = store.Save(context.Background(), msg)

	// Set up the processor
	config := &outbox.Config{
		PollInterval:    100 * time.Millisecond,
		BatchSize:       10,
		MaxRetries:      3,
		Workers:         1,
		CleanupInterval: 0, // Disable cleanup for the test
	}

	proc := processor.NewProcessor(store, publisher, config)
	ctx := context.Background()

	if err := proc.Start(ctx); err != nil {
		t.Fatalf("Failed to start processor: %v", err)
	}

	// Wait for the message to be processed
	time.Sleep(500 * time.Millisecond)

	_ = proc.Stop()

	// Verify the message was published
	published := publisher.GetPublished()
	if len(published) != 1 {
		t.Errorf("Expected 1 published message, got %d", len(published))
	}

	if len(published) > 0 && published[0].ID != msg.ID {
		t.Errorf("Expected message ID %s, got %s", msg.ID, published[0].ID)
	}
}

func TestProcessor_RetryOnFailure(t *testing.T) {
	store := mock.NewStore()
	publisher := mock.NewPublisher()

	// Make the publisher fail
	publisher.SetShouldFail(true)

	msg := &outbox.Message{
		ID:          "test-retry",
		AggregateID: "agg-retry",
		EventType:   "test.event",
		Payload:     []byte(`{}`),
		Status:      outbox.MessageStatusPending,
		CreatedAt:   time.Now(),
		RetryCount:  0,
	}
	_ = store.Save(context.Background(), msg)

	config := &outbox.Config{
		PollInterval:    100 * time.Millisecond,
		BatchSize:       10,
		MaxRetries:      2,
		RetryDelay:      50 * time.Millisecond,
		Workers:         1,
		CleanupInterval: 0,
	}

	proc := processor.NewProcessor(store, publisher, config)
	ctx := context.Background()
	if err := proc.Start(ctx); err != nil {
		t.Fatalf("Failed to start processor: %v", err)
	}

	// Wait for several attempts
	time.Sleep(500 * time.Millisecond)
	_ = proc.Stop()

	// Verify the retry count increased
	all := store.GetAll()
	if len(all) > 0 && all[0].RetryCount < 1 {
		t.Errorf("Expected retry count >= 1, got %d", all[0].RetryCount)
	}

	// Verify the message was not published
	published := publisher.GetPublished()
	if len(published) > 0 {
		t.Error("Expected no published messages due to failure")
	}
}

func TestProcessor_MaxRetriesExceeded(t *testing.T) {
	store := mock.NewStore()
	publisher := mock.NewPublisher()
	publisher.SetShouldFail(true)

	msg := &outbox.Message{
		ID:          "test-max-retry",
		AggregateID: "agg-max-retry",
		EventType:   "test.event",
		Payload:     []byte(`{}`),
		Status:      outbox.MessageStatusPending,
		CreatedAt:   time.Now(),
		RetryCount:  3, // Already retried 3 times
	}
	_ = store.Save(context.Background(), msg)

	config := &outbox.Config{
		PollInterval:    100 * time.Millisecond,
		BatchSize:       10,
		MaxRetries:      3,
		Workers:         1,
		CleanupInterval: 0,
	}

	proc := processor.NewProcessor(store, publisher, config)
	ctx := context.Background()
	if err := proc.Start(ctx); err != nil {
		t.Fatalf("Failed to start processor: %v", err)
	}

	time.Sleep(300 * time.Millisecond)
	_ = proc.Stop()

	// Message should not be processed again (retry count stays 3)
	all := store.GetAll()
	if len(all) > 0 && all[0].RetryCount != 3 {
		t.Errorf("Expected retry count to remain 3, got %d", all[0].RetryCount)
	}
}
