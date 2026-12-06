# Outbox Pattern Library for Go

[![CI](https://img.shields.io/github/actions/workflow/status/navidmafakheri/outbox-go/ci.yml?branch=main)](https://github.com/navidmafakheri/outbox-go/actions/workflows/ci.yml)
[![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/navidmafakheri/outbox-go/badges/coverage-badge.json)](https://github.com/navidmafakheri/outbox-go/actions/workflows/ci.yml)

A small Go library for implementing the transactional outbox pattern with MySQL/MariaDB as the store and RabbitMQ as the publisher.

## Features

- **Transaction support**: save a message inside your business transaction — it commits or rolls back with your data
- **At-least-once delivery**: messages are never lost; consumers must be idempotent
- **Atomic claiming**: multiple workers and multiple application replicas never claim the same message
- **Crash recovery**: a claim that goes stale (worker died mid-publish) is automatically reclaimed after a lease expires
- **Retry with backoff**: failed publishes retry with exponential backoff, then move to a `dead` state for manual replay
- **Scheduled delivery**: delay a message by setting `AvailableAt` in the future
- **Graceful shutdown**: idempotent `Stop`, blocking `Run(ctx)`, workers finish their in-flight message
- **Extensible**: implement `Store` or `Publisher` to add a database or broker

## Delivery semantics

This library provides **at-least-once** delivery. A message is removed from the outbox only after the broker confirms it. If the process crashes after publishing but before recording success, the message is reclaimed and published again. **Consumers must be idempotent** (deduplicate on the message ID, which is published as `MessageId` and the `x-message-id` header). Exactly-once delivery is not possible with this pattern and is not claimed.

## Installation

```bash
go get github.com/navid/outbox-go
```

Requires Go 1.21+. Only two dependencies: `go-sql-driver/mysql` and `rabbitmq/amqp091-go`.

## Quick start

### 1. Store and publisher

```go
import (
    "github.com/navid/outbox-go"
    "github.com/navid/outbox-go/store/mysql"
    "github.com/navid/outbox-go/publisher/rabbitmq"
)

store, err := mysql.NewStore(&mysql.Config{
    DSN:       "root:password@tcp(localhost:3306)/mydb?parseTime=true",
    TableName: "outbox",
})

// Creates the table if it doesn't exist. In production, prefer managing the
// schema (store/mysql/schema.sql) with your migration tool.
err = store.CreateTable(context.Background())

publisher, err := rabbitmq.NewPublisher(&rabbitmq.Config{
    URL:          "amqp://guest:guest@localhost:5672/",
    Exchange:     "events",
    ExchangeType: "topic",
    Durable:      true,
})
```

### 2. Save a message in a business transaction

```go
outboxService := outbox.NewOutboxService(store)

tx, err := db.BeginTx(ctx, nil)
if err != nil {
    return err
}
defer tx.Rollback() // no-op after Commit

if _, err := tx.ExecContext(ctx,
    "INSERT INTO orders (id, customer_id, amount) VALUES (?, ?, ?)",
    order.ID, order.CustomerID, order.Amount); err != nil {
    return err
}

payload, _ := json.Marshal(OrderCreated{OrderID: order.ID})
if err := outboxService.SaveInTx(ctx, tx, &outbox.Message{
    AggregateID: order.ID,
    EventType:   "order.created",
    Payload:     payload,
}); err != nil {
    return err
}

return tx.Commit() // business row and outbox row commit together
```

### 3. Scheduled delivery

```go
err := outboxService.Save(ctx, &outbox.Message{
    AggregateID: "user-789",
    EventType:   "user.created",
    Payload:     payload,
    AvailableAt: time.Now().Add(5 * time.Minute), // claimable in 5 minutes
})
```

### 4. Run the processor

```go
import "github.com/navid/outbox-go/processor"

config := outbox.DefaultConfig()
config.Workers = 4

proc, err := processor.NewProcessor(store, publisher, config)
if err != nil {
    log.Fatal(err) // invalid config
}

// Blocks until ctx is canceled, then stops gracefully.
if err := proc.Run(ctx); err != nil {
    log.Fatal(err)
}
```

`Start`/`Stop` are also available for manual lifecycle control. `Stop` is idempotent and safe to call concurrently; `Start` may be called again after `Stop`.

## Message lifecycle

```
pending ──claim──► processing ──publish ok──► processed ──(cleanup)──► deleted
   ▲                  │
   │                  └──publish fail──► failed (available_at = now + backoff)
   │                                        │  retry_count >= MaxRetries
   └────────────── replay ◄── dead ◄────────┘
```

- **Claim**: a worker atomically claims a batch (`UPDATE ... SET claim_token` in a transaction). Exactly one worker wins each message.
- **Complete**: only the claim's token holder can mark it `processed`. A stale token is rejected (`ErrClaimLost`).
- **Fail**: schedules a retry at `available_at`, or moves to `dead` when retries are exhausted.
- **Stale claim**: a `processing` row whose claim is older than `ClaimLease` is reclaimed automatically (crash recovery).
- **Replay**: `store.Replay(ctx, id)` returns a `dead` message to `pending`.

## Configuration

```go
type Config struct {
    PollInterval    time.Duration // between polls (default 1s)
    BatchSize       int           // messages per claim (default 100)
    MaxRetries      int           // before a message goes dead (default 3)
    RetryDelay      time.Duration // base backoff; doubles each retry (default 5s)
    CleanupInterval time.Duration // between cleanup runs (default 1h; 0 disables)
    CleanupAfter    time.Duration // delete processed messages older than (default 24h)
    Workers         int           // concurrent workers (default 1)
    ClaimLease      time.Duration // reclaim a claim idle this long (default 60s)
    PublishTimeout  time.Duration // bound a single publish (default 30s; must be < ClaimLease)
}
```

`ClaimLease` must exceed your worst-case publish duration. If a publish legitimately takes longer than the lease, another worker may reclaim and republish the message (a duplicate — safe with idempotent consumers). `PublishTimeout` bounds each publish attempt; keep it below `ClaimLease`.

## Database schema

See [`store/mysql/schema.sql`](store/mysql/schema.sql). The table is auto-created by `CreateTable`; for production, manage it with your migration tool. Key columns:

| Column | Purpose |
|--------|---------|
| `available_at` | when the message becomes claimable (scheduling + retry backoff) |
| `claimed_at` / `claim_token` | claim lease and ownership for atomic, recoverable claiming |

## Observability

Implement `outbox.Metrics` to export the processor's signals (the set is deliberately small, with no high-cardinality labels like message IDs or error strings):

```go
type Metrics interface {
    MessagePublished()                       // counter: broker-confirmed publishes
    MessageFailed()                          // counter: failed publish attempts
    MessageRetried()                         // counter: retries scheduled
    MessageDeadLettered()                    // counter: messages moved to dead
    ClaimLost()                              // counter: complete/fail hit a reclaimed row
    ObserveBacklog(pending int, oldest time.Duration) // gauge: claimable backlog + oldest age
}
```

Recommended Prometheus mapping and queries:

| Signal | Metric | Alert / panel |
|--------|--------|---------------|
| `MessagePublished` | `outbox_published_total` counter | `rate(outbox_published_total[5m])` — throughput |
| `MessageFailed` | `outbox_publish_failed_total` counter | `rate(...) > 0.1` — broker trouble |
| `MessageRetried` | `outbox_retries_total` counter | rising rate — flapping consumer |
| `MessageDeadLettered` | `outbox_dead_total` counter | `increase(...[1h]) > 0` — poison messages |
| `ClaimLost` | `outbox_claim_lost_total` counter | `rate(...) > 0` — duplicate-worker symptom |
| `ObserveBacklog` | `outbox_pending` / `outbox_oldest_pending_seconds` gauges | `outbox_pending > 1000` or `outbox_oldest_pending_seconds > 300` — stuck pipeline |

One dashboard covers incident response: backlog + oldest-age on top, publish rate vs failure rate in the middle, retries/dead/claim-lost on the bottom.

## Extending

Implement `outbox.Store` for a new database or `outbox.Publisher` for a new broker. The processor depends only on these interfaces.

## Example

See [`examples/basic`](examples/basic/main.go) for a complete runnable example (`make docker-up && make run-example`).

## License

MIT
