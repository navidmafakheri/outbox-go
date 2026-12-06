# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project

A Go library (not an application) implementing the transactional outbox pattern: MySQL/MariaDB as the store, RabbitMQ as the publisher. Not a git repository yet. Go 1.21, only two external deps (`go-sql-driver/mysql`, `rabbitmq/amqp091-go`). Module path is `github.com/navid/outbox-go` — internal imports rely on it, so update all imports if it ever changes. Go code/comments are in English; the README is in English.

## Commands

- `make test` — unit tests (`go test -v ./...`), no infra needed; they run against `mock/`
- `make test-integration` — `-tags=integration`, requires `make docker-up` first (MySQL + RabbitMQ)
- Run a single test: `go test -v -run TestName ./processor`
- `make docker-up` / `make docker-down` — start/stop MySQL (:3306) + RabbitMQ (:5672, mgmt :15672) via docker-compose
- `make lint` — golangci-lint; `make fmt` — go fmt + goimports
- `make run-example` — build & run `examples/basic` (needs docker-up)

## Architecture

Three root-level interfaces in `outbox.go` (`Store`, `Publisher`) and `processor` decouple everything — concrete implementations live in subpackages and are injected:

- `outbox.go` — `Message`, `MessageStatus` (pending → processing → processed | failed), `Store` + `Publisher` interfaces, `OutboxService` (write side: `Save` / `SaveInTx` inside a caller-managed `*sql.Tx` via `tx interface{}` type assertion)
- `config.go` — processor `Config` + `DefaultConfig()`
- `processor/processor.go` — read side: N worker goroutines polling `GetPending` on a ticker, per-message flow `MarkAsProcessing` → `Publish` → `MarkAsProcessed`/`MarkAsFailed`, plus a periodic cleanup goroutine deleting processed messages older than `CleanupAfter`. Retry is linear backoff (`RetryDelay * RetryCount`), based on `CreatedAt`.
- `store/mysql/mysql.go` — MySQL store; `CreateTable` auto-creates the `outbox` table (schema also documented in README.md)
- `publisher/rabbitmq/rabbitmq.go` — RabbitMQ publisher
- `mock/` — hand-written mock Store/Publisher used by unit tests

To add a new database or broker, implement `Store` or `Publisher` from `outbox.go` — nothing else changes.
