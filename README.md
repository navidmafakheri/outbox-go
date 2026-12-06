# Outbox Pattern Library for Go

A simple and extensible Go library for implementing the Outbox pattern with MySQL/MariaDB and RabbitMQ support.

## Features

- ✅ **Interface-based Design**: No dependency on specific database or message broker
- ✅ **Transaction Support**: Save messages within the same database transaction
- ✅ **Automatic Retry**: Automatic retry for failed messages
- ✅ **Concurrent Processing**: Parallel processing with multiple workers
- ✅ **Automatic Cleanup**: Automatic deletion of processed messages
- ✅ **Graceful Shutdown**: Safe processor shutdown
- ✅ **Extensible**: Support for additional databases and message brokers
- ✅ **Sortable IDs**: Timestamp-based IDs for better database indexing
- ✅ **Scheduled Delivery**: Delay message processing with `scheduled_at`
- ✅ **Metrics**: Built-in interface for tracking metrics

## Installation

```bash
go get github.com/navidmafakheri/outbox-go
```

## Quick Start

### 1. Setup Store and Publisher

```go
import (
    "context"
    "time"

    "github.com/navidmafakheri/outbox-go"
    "github.com/navidmafakheri/outbox-go/store/mysql"
    "github.com/navidmafakheri/outbox-go/publisher/rabbitmq"
)

// Create MySQL store
store, err := mysql.NewStore(&mysql.Config{
    DSN:       "root:password@tcp(localhost:3306)/mydb?parseTime=true",
    TableName: "outbox",
})

// Create outbox table
store.CreateTable(context.Background())

// Create RabbitMQ publisher
publisher, err := rabbitmq.NewPublisher(&rabbitmq.Config{
    URL:          "amqp://guest:guest@localhost:5672/",
    Exchange:     "events",
    ExchangeType: "topic",
    Durable:      true,
})
```

### 2. Save Message Without Transaction

```go
outboxService := outbox.NewOutboxService(store, publisher)

msg := &outbox.Message{
    AggregateID: "user-123",
    EventType:   "user.created",
    Payload:     []byte(`{"name": "John Doe"}`),
    Metadata: map[string]string{
        "source": "user-service",
    },
}

err := outboxService.Save(context.Background(), msg)
```

### 3. Save Message Within Transaction

```go
tx, _ := db.BeginTx(ctx, nil)

// Make database changes
_, err = tx.ExecContext(ctx, "INSERT INTO users ...")

// Save event in the same transaction
msg := &outbox.Message{
    AggregateID: "user-456",
    EventType:   "user.created",
    Payload:     payload,
}

err = outboxService.SaveInTx(ctx, tx, msg)

// Commit transaction
tx.Commit()
```

### 4. Save Message with Scheduled Delivery

```go
msg := &outbox.Message{
    AggregateID: "user-789",
    EventType:   "user.created",
    Payload:     payload,
    ScheduledAt: time.Now().Add(5 * time.Minute), // Delay 5 minutes
}

err := outboxService.Save(context.Background(), msg)
```

### 5. Setup and Start Processor

```go
import "github.com/navidmafakheri/outbox-go/processor"

// Configure processor
config := outbox.DefaultConfig()
config.PollInterval = 2 * time.Second
config.BatchSize = 100
config.MaxRetries = 3
config.Workers = 4

// Create and start processor
proc := processor.NewProcessor(store, publisher, config)
proc.Start(context.Background())

// Stop gracefully
proc.Stop()
```

### 6. Setup Metrics

```go
// Use the no-op metrics (default) or implement your own
type MyMetrics struct{}

func (m *MyMetrics) RecordProcessed(workerID int)         { /* track count */ }
func (m *MyMetrics) RecordFailed(workerID int, err error) { /* track failures */ }
func (m *MyMetrics) RecordPublished()                     { /* track published */ }
func (m *MyMetrics) RecordBacklog(count int)              { /* track pending */ }
func (m *MyMetrics) RecordRetry()                         { /* track retries */ }

proc.SetMetrics(&MyMetrics{})
```

## Database Schema

The outbox table is auto-created:

```sql
CREATE TABLE outbox (
    id VARCHAR(255) PRIMARY KEY,
    aggregate_id VARCHAR(255) NOT NULL,
    event_type VARCHAR(255) NOT NULL,
    payload LONGBLOB NOT NULL,
    metadata JSON,
    created_at TIMESTAMP(6) NOT NULL,
    processed_at TIMESTAMP(6) NULL,
    scheduled_at TIMESTAMP(6) NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'pending',
    retry_count INT NOT NULL DEFAULT 0,
    last_error TEXT,
    INDEX idx_status_created (status, created_at),
    INDEX idx_status_processed (status, processed_at),
    INDEX idx_aggregate (aggregate_id),
    INDEX idx_event_type (event_type)
);
```

| Column | Description |
|--------|-------------|
| `id` | 128-bit sortable ID (timestamp + random) |
| `scheduled_at` | Optional future timestamp for delayed processing |

## Processor Configuration

```go
type Config struct {
    PollInterval    time.Duration  // Polling interval (default: 1s)
    BatchSize       int            // Messages per batch (default: 100)
    MaxRetries      int            // Maximum retry attempts (default: 3)
    RetryDelay      time.Duration  // Delay between retries (default: 5s)
    CleanupInterval time.Duration  // Cleanup frequency (default: 1h)
    CleanupAfter    time.Duration  // Delete messages older than (default: 24h)
    Workers         int            // Concurrent workers (default: 1)
}
```

## Adding Database Support

Implement the `Store` interface:

```go
type Store interface {
    Save(ctx context.Context, msg *Message) error
    SaveInTx(ctx context.Context, tx interface{}, msg *Message) error
    GetPending(ctx context.Context, limit int) ([]*Message, error)
    MarkAsProcessing(ctx context.Context, id string) error
    MarkAsProcessed(ctx context.Context, id string) error
    MarkAsFailed(ctx context.Context, id string, err error) error
    Delete(ctx context.Context, id string) error
    DeleteOlderThan(ctx context.Context, duration time.Duration) error
    Close() error
}
```

## Adding Message Broker Support

Implement the `Publisher` interface:

```go
type Publisher interface {
    Publish(ctx context.Context, msg *Message) error
    Close() error
}
```

## Complete Example

See `examples/basic/main.go` for a complete working example.

## License

MIT
