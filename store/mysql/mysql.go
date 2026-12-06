package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/navidmafakheri/outbox-go"
)

var tableNamePattern = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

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

// NewStore creates a new MySQL store. The DSN must enable parseTime so
// TIMESTAMP columns scan into time.Time.
func NewStore(cfg *Config) (*Store, error) {
	dsnCfg, err := mysqldriver.ParseDSN(cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("invalid DSN: %w", err)
	}
	if !dsnCfg.ParseTime {
		return nil, fmt.Errorf("DSN must set parseTime=true so timestamps scan into time.Time")
	}

	db, err := sql.Open("mysql", cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	tableName := cfg.TableName
	if tableName == "" {
		tableName = "outbox"
	}
	if !tableNamePattern.MatchString(tableName) {
		_ = db.Close()
		return nil, fmt.Errorf("invalid table name %q", tableName)
	}

	return &Store{db: db, tableName: tableName}, nil
}

// NewStoreWithDB creates a new MySQL store with an existing database connection
func NewStoreWithDB(db *sql.DB, tableName string) (*Store, error) {
	if tableName == "" {
		tableName = "outbox"
	}
	if !tableNamePattern.MatchString(tableName) {
		return nil, fmt.Errorf("invalid table name %q", tableName)
	}
	return &Store{db: db, tableName: tableName}, nil
}

// CreateTable creates the outbox table if it doesn't exist.
// For production deployments prefer managing this schema through your
// migration tool; see schema.sql in this package.
func (s *Store) CreateTable(ctx context.Context) error {
	query := fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id VARCHAR(255) PRIMARY KEY,
			aggregate_id VARCHAR(255) NOT NULL,
			event_type VARCHAR(255) NOT NULL,
			payload LONGBLOB NOT NULL,
			metadata JSON,
			created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			available_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			claimed_at TIMESTAMP(6) NULL,
			claim_token VARCHAR(64) NULL,
			processed_at TIMESTAMP(6) NULL,
			status VARCHAR(20) NOT NULL DEFAULT 'pending',
			retry_count INT NOT NULL DEFAULT 0,
			last_error TEXT,
			INDEX idx_claim (status, available_at, created_at),
			INDEX idx_cleanup (status, processed_at),
			INDEX idx_aggregate (aggregate_id)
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
func (s *Store) SaveInTx(ctx context.Context, tx *sql.Tx, msg *outbox.Message) error {
	if tx == nil {
		return outbox.ErrTransactionRequired
	}
	return s.save(ctx, tx, msg)
}

type executor interface {
	ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error)
}

func (s *Store) save(ctx context.Context, exec executor, msg *outbox.Message) error {
	metadata, err := marshalMetadata(msg.Metadata)
	if err != nil {
		return err
	}

	// Zero timestamps mean "now": a zero time.Time would be rejected by
	// MySQL as '0000-00-00' under strict mode.
	createdAt := msg.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now()
	}
	availableAt := msg.AvailableAt
	if availableAt.IsZero() {
		availableAt = createdAt
	}
	status := msg.Status
	if status == "" {
		status = outbox.MessageStatusPending
	}

	query := fmt.Sprintf(`
		INSERT INTO %s (id, aggregate_id, event_type, payload, metadata, created_at, available_at, status, retry_count)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, s.tableName)

	_, err = exec.ExecContext(ctx, query,
		msg.ID,
		msg.AggregateID,
		msg.EventType,
		msg.Payload,
		metadata,
		createdAt,
		availableAt,
		status,
		msg.RetryCount,
	)
	if err != nil {
		return fmt.Errorf("failed to insert outbox message: %w", err)
	}
	return nil
}

// ClaimBatch atomically claims up to limit due messages and returns exactly
// the rows claimed with this token. Due means: pending or failed with
// available_at reached, or processing with a claim older than lease (stale
// claim recovery after a crash).
//
// token MUST be unique per call (the processor generates a fresh one for
// every batch). The read-back selects by token, so a reused token would also
// match rows claimed in an earlier batch that are still being processed.
//
// The whole operation runs in a transaction: the UPDATE takes row locks on
// the claimed rows and the read of those rows happens before commit, so a
// concurrent claimant blocks on the locked rows, re-evaluates the predicate
// after this transaction commits (finding them freshly claimed), and never
// receives the same message.
//
// Under high contention concurrent claim UPDATEs can deadlock (MySQL error
// 1213) or hit a lock-wait timeout (1205); both are transient and the
// transaction is rolled back, so the claim is retried a few times.
func (s *Store) ClaimBatch(ctx context.Context, token string, limit int, lease time.Duration) ([]*outbox.Message, error) {
	const maxAttempts = 4
	var err error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		var messages []*outbox.Message
		messages, err = s.claimBatchOnce(ctx, token, limit, lease)
		if err == nil {
			return messages, nil
		}
		if !isRetryableLockError(err) {
			return nil, err
		}
		// Back off briefly before retrying a deadlocked/lock-wait claim.
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(attempt+1) * 5 * time.Millisecond):
		}
	}
	return nil, fmt.Errorf("failed to claim messages after %d attempts: %w", maxAttempts, err)
}

// isRetryableLockError reports whether err is a transient InnoDB lock error
// (deadlock or lock-wait timeout) that is safe to retry.
func isRetryableLockError(err error) bool {
	var mysqlErr *mysqldriver.MySQLError
	if errors.As(err, &mysqlErr) {
		return mysqlErr.Number == 1213 || mysqlErr.Number == 1205
	}
	return false
}

func (s *Store) claimBatchOnce(ctx context.Context, token string, limit int, lease time.Duration) ([]*outbox.Message, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to begin claim transaction: %w", err)
	}
	defer tx.Rollback() // no-op after Commit

	claim := fmt.Sprintf(`
		UPDATE %s
		SET status = ?, claim_token = ?, claimed_at = NOW(6)
		WHERE (status IN (?, ?) AND available_at <= NOW(6))
		   OR (status = ? AND claimed_at < NOW(6) - INTERVAL ? MICROSECOND)
		ORDER BY created_at, id
		LIMIT ?
	`, s.tableName)

	res, err := tx.ExecContext(ctx, claim,
		outbox.MessageStatusProcessing, token,
		outbox.MessageStatusPending, outbox.MessageStatusFailed,
		outbox.MessageStatusProcessing, lease.Microseconds(),
		limit,
	)
	if err != nil {
		// Return the raw error so isRetryableLockError can inspect the
		// MySQL error number for deadlock/lock-wait retries.
		return nil, err
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return nil, fmt.Errorf("failed to read claim count: %w", err)
	}
	if affected == 0 {
		return nil, nil
	}

	read := fmt.Sprintf(`
		SELECT id, aggregate_id, event_type, payload, metadata, created_at, available_at,
		       claimed_at, processed_at, status, retry_count, last_error
		FROM %s
		WHERE claim_token = ? AND status = ?
		ORDER BY created_at, id
	`, s.tableName)

	rows, err := tx.QueryContext(ctx, read, token, outbox.MessageStatusProcessing)
	if err != nil {
		return nil, fmt.Errorf("failed to read claimed messages: %w", err)
	}

	var messages []*outbox.Message
	for rows.Next() {
		msg, err := scanMessage(rows)
		if err != nil {
			_ = rows.Close()
			return nil, err
		}
		messages = append(messages, msg)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("failed to commit claim: %w", err)
	}
	return messages, nil
}

// Complete marks a claimed message as processed. The update is predicated on
// the claim token: if the claim expired and the message was reclaimed (or it
// was already completed), no row matches and ErrClaimLost is returned.
func (s *Store) Complete(ctx context.Context, id, token string) error {
	query := fmt.Sprintf(`
		UPDATE %s
		SET status = ?, processed_at = NOW(6), claim_token = NULL, claimed_at = NULL
		WHERE id = ? AND status = ? AND claim_token = ?
	`, s.tableName)

	res, err := s.db.ExecContext(ctx, query,
		outbox.MessageStatusProcessed, id, outbox.MessageStatusProcessing, token)
	if err != nil {
		return fmt.Errorf("failed to complete message: %w", err)
	}
	return claimResult(res)
}

// Fail records a failed publish attempt. The message becomes claimable at
// retryAt, or dead when the retry budget is exhausted.
func (s *Store) Fail(ctx context.Context, id, token string, cause error, retryAt time.Time, dead bool) error {
	status := outbox.MessageStatusFailed
	if dead {
		status = outbox.MessageStatusDead
	}

	errorText := ""
	if cause != nil {
		errorText = cause.Error()
	}

	query := fmt.Sprintf(`
		UPDATE %s
		SET status = ?, retry_count = retry_count + 1, last_error = ?,
		    available_at = ?, claim_token = NULL, claimed_at = NULL
		WHERE id = ? AND status = ? AND claim_token = ?
	`, s.tableName)

	res, err := s.db.ExecContext(ctx, query,
		status, errorText, retryAt, id, outbox.MessageStatusProcessing, token)
	if err != nil {
		return fmt.Errorf("failed to mark message as failed: %w", err)
	}
	return claimResult(res)
}

// Replay resets a dead message back to pending.
func (s *Store) Replay(ctx context.Context, id string) error {
	query := fmt.Sprintf(`
		UPDATE %s
		SET status = ?, available_at = NOW(6), claim_token = NULL, claimed_at = NULL
		WHERE id = ? AND status = ?
	`, s.tableName)

	res, err := s.db.ExecContext(ctx, query,
		outbox.MessageStatusPending, id, outbox.MessageStatusDead)
	if err != nil {
		return fmt.Errorf("failed to replay message: %w", err)
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to read replay count: %w", err)
	}
	if affected == 0 {
		return outbox.ErrMessageNotFound
	}
	return nil
}

// Delete removes a processed message from the store
func (s *Store) Delete(ctx context.Context, id string) error {
	query := fmt.Sprintf(`DELETE FROM %s WHERE id = ?`, s.tableName)
	_, err := s.db.ExecContext(ctx, query, id)
	return err
}

// DeleteOlderThan removes processed messages older than the given duration
func (s *Store) DeleteOlderThan(ctx context.Context, duration time.Duration) error {
	query := fmt.Sprintf(`
		DELETE FROM %s
		WHERE status = ? AND processed_at < NOW(6) - INTERVAL ? MICROSECOND
	`, s.tableName)

	_, err := s.db.ExecContext(ctx, query, outbox.MessageStatusProcessed, duration.Microseconds())
	return err
}

// Close closes the store connection
func (s *Store) Close() error {
	return s.db.Close()
}

// Backlog reports the number of claimable messages (pending or failed with
// available_at reached) and the age of the oldest one.
func (s *Store) Backlog(ctx context.Context) (int, time.Duration, error) {
	query := fmt.Sprintf(`
		SELECT COUNT(*), COALESCE(TIMESTAMPDIFF(MICROSECOND, MIN(created_at), NOW(6)), 0)
		FROM %s
		WHERE status IN (?, ?) AND available_at <= NOW(6)
	`, s.tableName)

	var pending int
	var oldestMicros int64
	if err := s.db.QueryRowContext(ctx, query,
		outbox.MessageStatusPending, outbox.MessageStatusFailed,
	).Scan(&pending, &oldestMicros); err != nil {
		return 0, 0, fmt.Errorf("failed to query backlog: %w", err)
	}
	return pending, time.Duration(oldestMicros) * time.Microsecond, nil
}

func claimResult(res sql.Result) error {
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to read affected rows: %w", err)
	}
	if affected == 0 {
		return outbox.ErrClaimLost
	}
	return nil
}
