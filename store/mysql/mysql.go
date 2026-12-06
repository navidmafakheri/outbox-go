package mysql

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/navid/outbox-go"
)

// Store is a MySQL implementation of the outbox store
type Store struct {
	db        *sql.DB
	tableName string
}

// Config holds the MySQL store configuration
type Config struct {
	DSN       string
	TableName string
}

// NewStore creates a new MySQL store
func NewStore(cfg *Config) (*Store, error) {
	db, err := sql.Open("mysql", cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	tableName := cfg.TableName
	if tableName == "" {
		tableName = "outbox"
	}

	store := &Store{
		db:        db,
		tableName: tableName,
	}

	return store, nil
}

// NewStoreWithDB creates a new MySQL store with an existing database connection
func NewStoreWithDB(db *sql.DB, tableName string) *Store {
	if tableName == "" {
		tableName = "outbox"
	}
	return &Store{
		db:        db,
		tableName: tableName,
	}
}

// CreateTable creates the outbox table if it doesn't exist
func (s *Store) CreateTable(ctx context.Context) error {
	query := fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id VARCHAR(255) PRIMARY KEY,
			aggregate_id VARCHAR(255) NOT NULL,
			event_type VARCHAR(255) NOT NULL,
			payload LONGBLOB NOT NULL,
			metadata JSON,
			created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			processed_at TIMESTAMP(6) NULL,
			scheduled_at TIMESTAMP(6) NULL,
			status VARCHAR(50) NOT NULL DEFAULT 'pending',
			retry_count INT NOT NULL DEFAULT 0,
			last_error TEXT,
			INDEX idx_status_created (status, created_at),
			INDEX idx_status_processed (status, processed_at),
			INDEX idx_aggregate (aggregate_id),
			INDEX idx_event_type (event_type)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
	`, s.tableName)

	_, err := s.db.ExecContext(ctx, query)
	return err
}

// Save stores a new message in the outbox
func (s *Store) Save(ctx context.Context, msg *outbox.Message) error {
	return s.save(ctx, s.db, msg)
}

// SaveInTx stores a new message within an existing transaction
func (s *Store) SaveInTx(ctx context.Context, tx interface{}, msg *outbox.Message) error {
	sqlTx, ok := tx.(*sql.Tx)
	if !ok {
		return outbox.ErrTransactionRequired
	}
	return s.save(ctx, sqlTx, msg)
}

type executor interface {
	ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error)
}

func (s *Store) save(ctx context.Context, exec executor, msg *outbox.Message) error {
	metadata, err := json.Marshal(msg.Metadata)
	if err != nil {
		return fmt.Errorf("failed to marshal metadata: %w", err)
	}

	query := fmt.Sprintf(`
		INSERT INTO %s (id, aggregate_id, event_type, payload, metadata, created_at, scheduled_at, status, retry_count)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, s.tableName)

	_, err = exec.ExecContext(ctx, query,
		msg.ID,
		msg.AggregateID,
		msg.EventType,
		msg.Payload,
		metadata,
		msg.CreatedAt,
		msg.ScheduledAt,
		msg.Status,
		msg.RetryCount,
	)

	return err
}

// GetPending retrieves pending messages with limit
func (s *Store) GetPending(ctx context.Context, limit int) ([]*outbox.Message, error) {
	query := fmt.Sprintf(`
		SELECT id, aggregate_id, event_type, payload, metadata, created_at, processed_at, scheduled_at,
		       status, retry_count, last_error
		FROM %s
		WHERE status = ? OR status = ?
		ORDER BY created_at ASC
		LIMIT ?
	`, s.tableName)

	rows, err := s.db.QueryContext(ctx, query, outbox.MessageStatusPending, outbox.MessageStatusFailed, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var messages []*outbox.Message
	for rows.Next() {
		msg, err := s.scanMessage(rows)
		if err != nil {
			return nil, err
		}
		messages = append(messages, msg)
	}

	return messages, rows.Err()
}

// MarkAsProcessing marks a message as being processed
func (s *Store) MarkAsProcessing(ctx context.Context, id string) error {
	query := fmt.Sprintf(`
		UPDATE %s 
		SET status = ?
		WHERE id = ?
	`, s.tableName)

	_, err := s.db.ExecContext(ctx, query, outbox.MessageStatusProcessing, id)
	return err
}

// MarkAsProcessed marks a message as successfully processed
func (s *Store) MarkAsProcessed(ctx context.Context, id string) error {
	query := fmt.Sprintf(`
		UPDATE %s 
		SET status = ?, processed_at = ?
		WHERE id = ?
	`, s.tableName)

	now := time.Now()
	_, err := s.db.ExecContext(ctx, query, outbox.MessageStatusProcessed, now, id)
	return err
}

// MarkAsFailed marks a message as failed with error details
func (s *Store) MarkAsFailed(ctx context.Context, id string, errMsg error) error {
	query := fmt.Sprintf(`
		UPDATE %s 
		SET status = ?, retry_count = retry_count + 1, last_error = ?
		WHERE id = ?
	`, s.tableName)

	errorText := ""
	if errMsg != nil {
		errorText = errMsg.Error()
	}

	_, err := s.db.ExecContext(ctx, query, outbox.MessageStatusFailed, errorText, id)
	return err
}

// Delete removes a processed message from the store
func (s *Store) Delete(ctx context.Context, id string) error {
	query := fmt.Sprintf(`DELETE FROM %s WHERE id = ?`, s.tableName)
	_, err := s.db.ExecContext(ctx, query, id)
	return err
}

// DeleteOlderThan removes processed messages older than the given duration
func (s *Store) DeleteOlderThan(ctx context.Context, duration time.Duration) error {
	cutoff := time.Now().Add(-duration)
	query := fmt.Sprintf(`
		DELETE FROM %s 
		WHERE status = ? AND processed_at < ?
	`, s.tableName)

	_, err := s.db.ExecContext(ctx, query, outbox.MessageStatusProcessed, cutoff)
	return err
}

// Close closes the store connection
func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) scanMessage(scanner interface {
	Scan(dest ...interface{}) error
}) (*outbox.Message, error) {
	var msg outbox.Message
	var metadataJSON []byte
	var processedAt sql.NullTime
	var scheduledAt sql.NullTime
	var lastError sql.NullString

	err := scanner.Scan(
		&msg.ID,
		&msg.AggregateID,
		&msg.EventType,
		&msg.Payload,
		&metadataJSON,
		&msg.CreatedAt,
		&processedAt,
		&scheduledAt,
		&msg.Status,
		&msg.RetryCount,
		&lastError,
	)
	if err != nil {
		return nil, err
	}

	if processedAt.Valid {
		msg.ProcessedAt = &processedAt.Time
	}

	if scheduledAt.Valid {
		msg.ScheduledAt = &scheduledAt.Time
	}

	if lastError.Valid {
		msg.LastError = lastError.String
	}

	if len(metadataJSON) > 0 {
		if err := json.Unmarshal(metadataJSON, &msg.Metadata); err != nil {
			return nil, fmt.Errorf("failed to unmarshal metadata: %w", err)
		}
	}

	return &msg, nil
}
