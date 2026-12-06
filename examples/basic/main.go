package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/navidmafakheri/outbox-go"
	"github.com/navidmafakheri/outbox-go/processor"
	"github.com/navidmafakheri/outbox-go/publisher/rabbitmq"
	"github.com/navidmafakheri/outbox-go/store/mysql"
)

// UserCreatedEvent represents a user created event
type UserCreatedEvent struct {
	UserID    string    `json:"user_id"`
	Email     string    `json:"email"`
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
}

func main() {
	// Database configuration
	dsn := "root:password@tcp(localhost:3306)/outbox_demo?parseTime=true"

	// Create MySQL store
	store, err := mysql.NewStore(&mysql.Config{
		DSN:       dsn,
		TableName: "outbox",
	})
	if err != nil {
		log.Fatalf("Failed to create store: %v", err)
	}
	defer store.Close()

	// Create outbox table
	ctx := context.Background()
	if err := store.CreateTable(ctx); err != nil {
		log.Fatalf("Failed to create table: %v", err)
	}
	log.Println("Outbox table created successfully")

	// Create RabbitMQ publisher
	pub, err := rabbitmq.NewPublisher(&rabbitmq.Config{
		URL:          "amqp://guest:guest@localhost:5672/",
		Exchange:     "events",
		ExchangeType: "topic",
		RoutingKey:   "", // Will use event type as routing key
		Durable:      true,
	})
	if err != nil {
		log.Fatalf("Failed to create publisher: %v", err)
	}
	defer pub.Close()

	// Create outbox service (write side: store only)
	outboxService := outbox.NewOutboxService(store)

	// Create and start processor
	config := outbox.DefaultConfig()
	config.PollInterval = 2 * time.Second
	config.BatchSize = 10
	config.MaxRetries = 3
	config.Workers = 2
	config.CleanupInterval = 10 * time.Minute
	config.CleanupAfter = 1 * time.Hour

	proc, err := processor.NewProcessor(store, pub, config)
	if err != nil {
		log.Fatalf("Failed to create processor: %v", err)
	}

	// Observability defaults to a no-op; pass an outbox.Observer via
	// proc.SetObserver to export signals (e.g. the Prometheus adapter in
	// observability/prometheus). See examples/observability.

	// Start processor in background
	if err := proc.Start(ctx); err != nil {
		log.Fatalf("Failed to start processor: %v", err)
	}

	// Example 1: Save a message without transaction
	log.Println("\n=== Example 1: Save message without transaction ===")
	event := UserCreatedEvent{
		UserID:    "user-123",
		Email:     "user@example.com",
		Name:      "John Doe",
		CreatedAt: time.Now(),
	}

	payload, err := json.Marshal(event)
	if err != nil {
		log.Fatalf("Failed to marshal event: %v", err)
	}
	msg := &outbox.Message{
		AggregateID: event.UserID,
		EventType:   "user.created",
		Payload:     payload,
		Metadata: map[string]string{
			"source":  "user-service",
			"version": "v1",
		},
	}

	if err := outboxService.Save(ctx, msg); err != nil {
		log.Fatalf("Failed to save message: %v", err)
	}
	log.Printf("Message saved: %s\n", msg.ID)

	// Example 2: Save a message within a transaction
	log.Println("\n=== Example 2: Save message within transaction ===")
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		log.Fatalf("Failed to open database: %v", err)
	}
	defer db.Close()

	// Create the users table up front: DDL causes an implicit commit in
	// MySQL, so it must not run inside the business transaction below.
	if _, err := db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS users (id VARCHAR(255) PRIMARY KEY, email VARCHAR(255), name VARCHAR(255))"); err != nil {
		log.Fatalf("Failed to create users table: %v", err)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		log.Fatalf("Failed to begin transaction: %v", err)
	}

	_, err = tx.ExecContext(ctx, "INSERT INTO users (id, email, name) VALUES (?, ?, ?)",
		"user-456", "jane@example.com", "Jane Smith")
	if err != nil {
		_ = tx.Rollback()
		log.Fatalf("Failed to insert user: %v", err)
	}

	// Save event in the same transaction
	event2 := UserCreatedEvent{
		UserID:    "user-456",
		Email:     "jane@example.com",
		Name:      "Jane Smith",
		CreatedAt: time.Now(),
	}

	payload2, err := json.Marshal(event2)
	if err != nil {
		log.Fatalf("Failed to marshal event: %v", err)
	}
	msg2 := &outbox.Message{
		AggregateID: event2.UserID,
		EventType:   "user.created",
		Payload:     payload2,
		Metadata: map[string]string{
			"source":  "user-service",
			"version": "v1",
		},
	}

	if err := outboxService.SaveInTx(ctx, tx, msg2); err != nil {
		_ = tx.Rollback()
		log.Fatalf("Failed to save message in transaction: %v", err)
	}

	// Commit transaction
	if err := tx.Commit(); err != nil {
		log.Fatalf("Failed to commit transaction: %v", err)
	}
	log.Printf("Message saved in transaction: %s\n", msg2.ID)

	log.Println("\n=== Processor is running. Press Ctrl+C to stop ===")
	log.Println("Messages will be processed and published to RabbitMQ...")

	// Wait for interrupt signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	<-sigCh

	// Stop processor gracefully
	log.Println("\nShutting down...")
	if err := proc.Stop(); err != nil {
		log.Printf("Error stopping processor: %v", err)
	}

	log.Println("Shutdown complete")
}
