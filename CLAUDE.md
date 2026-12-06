# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project

A Go library (not an application) implementing the transactional outbox pattern: MySQL/MariaDB as the store, RabbitMQ as the publisher. Go 1.23. Core deps: `go-sql-driver/mysql`, `rabbitmq/amqp091-go`; the optional `observability/prometheus` adapter adds `prometheus/client_golang`. Module path is `github.com/navidmafakheri/outbox-go` — internal imports rely on it, so update all imports if it ever changes. Go code/comments are in English; the README is in English.

## Commands

- `make test` — unit tests (`go test -v ./...`), no infra needed; they run against `mock/`
- `make test-integration` — `-tags=integration`, requires `make docker-up` first (MySQL + RabbitMQ)
- Run a single test: `go test -v -tags=integration -run TestName ./store/mysql`
- `make docker-up` / `make docker-down` — start/stop MySQL (:3306) + RabbitMQ (:5672, mgmt :15672) via docker-compose
- `make lint` — golangci-lint (CI pins v1.64.8; config is `.golangci.yml` in v1 format); `make fmt` — go fmt + goimports
- `make run-example` — build & run `examples/basic` (needs docker-up)
- CI: `.github/workflows/ci.yml` runs unit+lint (no infra), integration (MySQL/RabbitMQ services, `-tags=integration`), build, coverage

## Architecture

Delivery is **at-least-once**: a message leaves the outbox only after the broker confirms it; consumers must be idempotent. Root-level interfaces in `outbox.go` (`Store`, `Publisher`, `Metrics`) decouple everything — concrete implementations live in subpackages and are injected.

- `outbox.go` — `Message`, `MessageStatus` (pending → processing → processed | failed | dead), `Store` + `Publisher` + `Observer` interfaces, `OutboxService` (write side: `Save` / `SaveInTx` inside a caller-managed `*sql.Tx`; validates EventType + Payload; emits `MessageEnqueued`). `Metrics` is the deprecated legacy interface.
- `config.go` — processor `Config` + `DefaultConfig()` + `Validate()` (called by `NewProcessor`)
- `processor/processor.go` — read side: N worker goroutines. Per batch: `ClaimBatch` (unique token) → per message `Publish` (bounded by `PublishTimeout`) → `Complete`/`Fail`. Exponential backoff **with jitter** from failure time; exhausted messages go `dead`. A cleanup goroutine deletes processed messages older than `CleanupAfter`. Lifecycle: `Run(ctx)` blocks until cancel; `Start`/`Stop` (idempotent, restart-safe). Emits via `Observer` (`SetObserver`).
- `store/mysql/mysql.go` — MySQL store. `ClaimBatch` atomically claims due messages in a transaction (`UPDATE ... SET claim_token` + read-back by token) and retries on deadlock (1213) / lock-wait timeout (1205). `Complete`/`Fail` are token-predicated (`ErrClaimLost`). `CreateTable` auto-creates the table; reference schema in `store/mysql/schema.sql`.
- `publisher/rabbitmq/rabbitmq.go` — RabbitMQ publisher with publisher confirms, mandatory delivery + returned-message handling, reconnect on connection loss. Concurrent-safe.
- `observability/prometheus/` — optional Prometheus adapter for `Observer` (adds `prometheus/client_golang` dep; core stays dep-free).
- `mock/` — hand-written mock Store/Publisher for unit tests; the mock Store mirrors single-winner claim semantics.

Key invariants to preserve when editing:
- `ClaimBatch` token must be **unique per call** (the processor generates one per batch). The read-back selects by token; a reused token matches rows from an earlier still-open batch.
- `Complete`/`Fail` must stay predicated on `(id, status=processing, claim_token)` — that's what stops a stale worker clobbering a reclaimed row.
- Adding a database or broker = implement `Store` or `Publisher` from `outbox.go`; nothing else changes.
