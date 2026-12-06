package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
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

// CustomLogger implements a custom logger with color output
type CustomLogger struct {
	prefix string
}

func NewCustomLogger(prefix string) *CustomLogger {
	return &CustomLogger{prefix: prefix}
}

func (l *CustomLogger) Info(msg string, args ...interface{}) {
	log.Printf("\033[32m[INFO]\033[0m [%s] "+msg, append([]interface{}{l.prefix}, args...)...)
}

func (l *CustomLogger) Error(msg string, args ...interface{}) {
	log.Printf("\033[31m[ERROR]\033[0m [%s] "+msg, append([]interface{}{l.prefix}, args...)...)
}

func (l *CustomLogger) Debug(msg string, args ...interface{}) {
	log.Printf("\033[36m[DEBUG]\033[0m [%s] "+msg, append([]interface{}{l.prefix}, args...)...)
}

// OrderCreatedEvent represents an order created event
type OrderCreatedEvent struct {
	OrderID    string    `json:"order_id"`
	CustomerID string    `json:"customer_id"`
	Amount     float64   `json:"amount"`
	Items      []string  `json:"items"`
	CreatedAt  time.Time `json:"created_at"`
}

// OrderCancelledEvent represents an order cancelled event
type OrderCancelledEvent struct {
	OrderID     string    `json:"order_id"`
	Reason      string    `json:"reason"`
	CancelledAt time.Time `json:"cancelled_at"`
}

func main() {
	logger := NewCustomLogger("MAIN")
	logger.Info("Starting advanced outbox pattern example...")

	// Configuration from environment variables or defaults
	dbDSN := getEnv("DB_DSN", "root:password@tcp(localhost:3306)/outbox_demo?parseTime=true")
	rabbitURL := getEnv("RABBIT_URL", "amqp://guest:guest@localhost:5672/")

	// Set up the database
	db, err := sql.Open("mysql", dbDSN)
	if err != nil {
		logger.Error("Failed to open database: %v", err)
		os.Exit(1)
	}
	defer db.Close()

	// Connection pool settings
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)

	// Create the store
	store, err := mysql.NewStoreWithDB(db, "outbox_advanced")
	if err != nil {
		logger.Error("Failed to create store: %v", err)
		os.Exit(1)
	}
	defer store.Close()

	ctx := context.Background()
	if err := store.CreateTable(ctx); err != nil {
		logger.Error("Failed to create table: %v", err)
		os.Exit(1)
	}
	logger.Info("Database initialized")

	// Create the publisher
	pub, err := rabbitmq.NewPublisher(&rabbitmq.Config{
		URL:          rabbitURL,
		Exchange:     "orders",
		ExchangeType: "topic",
		Durable:      true,
	})
	if err != nil {
		logger.Error("Failed to create publisher: %v", err)
		os.Exit(1)
	}
	defer pub.Close()
	logger.Info("RabbitMQ publisher initialized")

	// Create the outbox service (write side: store only)
	outboxService := outbox.NewOutboxService(store)

	// Processor config with a custom logger
	config := &outbox.Config{
		PollInterval:    1 * time.Second,
		BatchSize:       50,
		MaxRetries:      5,
		RetryDelay:      3 * time.Second,
		CleanupInterval: 5 * time.Minute,
		CleanupAfter:    1 * time.Hour,
		Workers:         3,
	}

	proc, err := processor.NewProcessor(store, pub, config)
	if err != nil {
		logger.Error("Failed to create processor: %v", err)
		os.Exit(1)
	}
	proc.SetLogger(NewCustomLogger("PROCESSOR"))

	if err := proc.Start(ctx); err != nil {
		logger.Error("Failed to start processor: %v", err)
		os.Exit(1)
	}
	logger.Info("Processor started with %d workers", config.Workers)

	// Simulate various orders
	go simulateOrders(ctx, db, outboxService, logger)

	// Wait for the stop signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	logger.Info("Application is running. Press Ctrl+C to stop")
	logger.Info("RabbitMQ Management UI: http://localhost:15672 (guest/guest)")

	<-sigCh

	logger.Info("Shutting down gracefully...")
	if err := proc.Stop(); err != nil {
		logger.Error("Error stopping processor: %v", err)
	}

	logger.Info("Shutdown complete")
}

func simulateOrders(ctx context.Context, db *sql.DB, service *outbox.OutboxService, logger *CustomLogger) {
	// Create the orders table
	_, err := db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS orders (
			id VARCHAR(255) PRIMARY KEY,
			customer_id VARCHAR(255) NOT NULL,
			amount DECIMAL(10,2) NOT NULL,
			status VARCHAR(50) NOT NULL,
			created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
		)
	`)
	if err != nil {
		logger.Error("Failed to create orders table: %v", err)
		return
	}

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	orderCounter := 1

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Simulate order creation
			orderID := fmt.Sprintf("ORD-%d", orderCounter)
			customerID := fmt.Sprintf("CUST-%d", (orderCounter%5)+1)

			if err := createOrder(ctx, db, service, orderID, customerID); err != nil {
				logger.Error("Failed to create order: %v", err)
			} else {
				logger.Info("Order created: %s", orderID)
			}

			orderCounter++

			// Cancel one order for every 3 created
			if orderCounter%3 == 0 && orderCounter > 1 {
				cancelOrderID := fmt.Sprintf("ORD-%d", orderCounter-2)
				if err := cancelOrder(ctx, db, service, cancelOrderID); err != nil {
					logger.Error("Failed to cancel order: %v", err)
				} else {
					logger.Info("Order cancelled: %s", cancelOrderID)
				}
			}
		}
	}
}

func createOrder(ctx context.Context, db *sql.DB, service *outbox.OutboxService, orderID, customerID string) error {
	// Begin the transaction
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Insert the order into the database
	amount := 100.0 + float64(time.Now().Unix()%900)/10.0
	_, err = tx.ExecContext(ctx,
		"INSERT INTO orders (id, customer_id, amount, status) VALUES (?, ?, ?, ?)",
		orderID, customerID, amount, "pending")
	if err != nil {
		return err
	}

	// Create the event
	event := OrderCreatedEvent{
		OrderID:    orderID,
		CustomerID: customerID,
		Amount:     amount,
		Items:      []string{"Item-1", "Item-2"},
		CreatedAt:  time.Now(),
	}

	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}

	// Save to the outbox in the same transaction
	msg := &outbox.Message{
		AggregateID: orderID,
		EventType:   "order.created",
		Payload:     payload,
		Metadata: map[string]string{
			"customer_id": customerID,
			"source":      "order-service",
			"version":     "v1",
		},
	}

	if err := service.SaveInTx(ctx, tx, msg); err != nil {
		return err
	}

	// Commit the transaction
	return tx.Commit()
}

func cancelOrder(ctx context.Context, db *sql.DB, service *outbox.OutboxService, orderID string) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Update the order status
	result, err := tx.ExecContext(ctx,
		"UPDATE orders SET status = ? WHERE id = ? AND status = ?",
		"cancelled", orderID, "pending")
	if err != nil {
		return err
	}

	rows, _ := result.RowsAffected()
	if rows == 0 {
		return fmt.Errorf("order not found or already processed")
	}

	// Create the event
	event := OrderCancelledEvent{
		OrderID:     orderID,
		Reason:      "Customer request",
		CancelledAt: time.Now(),
	}

	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}

	msg := &outbox.Message{
		AggregateID: orderID,
		EventType:   "order.cancelled",
		Payload:     payload,
		Metadata: map[string]string{
			"source":  "order-service",
			"version": "v1",
		},
	}

	if err := service.SaveInTx(ctx, tx, msg); err != nil {
		return err
	}

	return tx.Commit()
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
