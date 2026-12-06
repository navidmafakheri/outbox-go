//go:build integration

package mysql

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/navidmafakheri/outbox-go"
)

func testDSN() string {
	if dsn := os.Getenv("DB_DSN"); dsn != "" {
		return dsn
	}
	return "root:password@tcp(localhost:3306)/outbox_test?parseTime=true"
}

func setupTestDB(t *testing.T) *Store {
	store, err := NewStore(&Config{
		DSN:       testDSN(),
		TableName: "outbox_test",
	})
	if err != nil {
		t.Skipf("Skipping test: unable to connect to database: %v", err)
	}

	ctx := context.Background()
	// Drop first so every test runs against the current schema.
	if _, err := store.db.ExecContext(ctx, "DROP TABLE IF EXISTS outbox_test"); err != nil {
		t.Fatalf("Failed to drop table: %v", err)
	}
	if err := store.CreateTable(ctx); err != nil {
		t.Fatalf("Failed to create table: %v", err)
	}

	return store
}

func cleanupTestDB(t *testing.T, store *Store) {
	ctx := context.Background()
	if _, err := store.db.ExecContext(ctx, "DROP TABLE IF EXISTS "+store.tableName); err != nil {
		t.Errorf("Failed to cleanup: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Errorf("Failed to close store: %v", err)
	}
}

func newMessage(id string) *outbox.Message {
	return &outbox.Message{
		ID:          id,
		AggregateID: "agg-" + id,
		EventType:   "test.event",
		Payload:     []byte(`{"test": true}`),
		CreatedAt:   time.Now(),
		Status:      outbox.MessageStatusPending,
	}
}

func mustSave(t *testing.T, store *Store, msg *outbox.Message) {
	t.Helper()
	if err := store.Save(context.Background(), msg); err != nil {
		t.Fatalf("Failed to save message %s: %v", msg.ID, err)
	}
}

func TestNewStore_RequiresParseTime(t *testing.T) {
	// A DSN without parseTime=true must be rejected up front rather than
	// failing later when scanning TIMESTAMP into time.Time.
	dsn := "root:password@tcp(localhost:3306)/outbox_test" // no parseTime
	if _, err := NewStore(&Config{DSN: dsn, TableName: "outbox_test"}); err == nil {
		t.Error("Expected error for DSN without parseTime=true")
	}
}

func TestStore_Save(t *testing.T) {
	store := setupTestDB(t)
	defer cleanupTestDB(t, store)

	ctx := context.Background()
	msg := newMessage("save-1")
	msg.Metadata = map[string]string{"key1": "value1"}
	mustSave(t, store, msg)

	token := "tok-save"
	claimed, err := store.ClaimBatch(ctx, token, 10, time.Minute)
	if err != nil {
		t.Fatalf("Failed to claim: %v", err)
	}
	if len(claimed) != 1 {
		t.Fatalf("Expected 1 message, got %d", len(claimed))
	}
	if claimed[0].ID != msg.ID {
		t.Errorf("Expected ID %s, got %s", msg.ID, claimed[0].ID)
	}
	if claimed[0].Metadata["key1"] != "value1" {
		t.Errorf("Expected metadata round-trip, got %v", claimed[0].Metadata)
	}
}

func TestStore_SaveInTx_CommitAndRollback(t *testing.T) {
	store := setupTestDB(t)
	defer cleanupTestDB(t, store)

	ctx := context.Background()

	// Create the business table outside the transaction: DDL causes an
	// implicit commit in MySQL and would break the rollback below.
	if _, err := store.db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS biz (id VARCHAR(64) PRIMARY KEY)"); err != nil {
		t.Fatalf("Failed to create biz table: %v", err)
	}
	// Drop biz before the store closes (defers run LIFO, so register this
	// after setupTestDB's cleanup is already deferred by the caller).
	defer func() {
		if _, err := store.db.ExecContext(ctx, "DROP TABLE IF EXISTS biz"); err != nil {
			t.Errorf("Failed to drop biz table: %v", err)
		}
	}()

	// Rollback: neither business row nor outbox row may survive.
	tx, err := store.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("Failed to begin tx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO biz (id) VALUES ('biz-rollback')"); err != nil {
		t.Fatalf("Failed to insert biz row: %v", err)
	}
	if err := store.SaveInTx(ctx, tx, newMessage("tx-rollback")); err != nil {
		t.Fatalf("SaveInTx failed: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback failed: %v", err)
	}

	claimed, err := store.ClaimBatch(ctx, "tok-rb", 10, time.Minute)
	if err != nil {
		t.Fatalf("ClaimBatch failed: %v", err)
	}
	if len(claimed) != 0 {
		t.Fatalf("Expected 0 messages after rollback, got %d", len(claimed))
	}

	// Commit: the outbox row must be claimable.
	tx2, err := store.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("Failed to begin tx2: %v", err)
	}
	if err := store.SaveInTx(ctx, tx2, newMessage("tx-commit")); err != nil {
		t.Fatalf("SaveInTx failed: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	claimed, err = store.ClaimBatch(ctx, "tok-cm", 10, time.Minute)
	if err != nil {
		t.Fatalf("ClaimBatch failed: %v", err)
	}
	if len(claimed) != 1 || claimed[0].ID != "tx-commit" {
		t.Fatalf("Expected [tx-commit] after commit, got %v", claimed)
	}
}

func TestIsRetryableLockError(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"deadlock 1213", &mysqldriver.MySQLError{Number: 1213}, true},
		{"lock wait timeout 1205", &mysqldriver.MySQLError{Number: 1205}, true},
		{"duplicate key 1062", &mysqldriver.MySQLError{Number: 1062}, false},
		{"other error", errors.New("connection refused"), false},
		{"nil", nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isRetryableLockError(tc.err); got != tc.want {
				t.Errorf("isRetryableLockError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestStore_ClaimBatch_Concurrent(t *testing.T) {
	store := setupTestDB(t)
	defer cleanupTestDB(t, store)

	ctx := context.Background()
	const total = 50
	for i := 0; i < total; i++ {
		mustSave(t, store, newMessage(fmt.Sprintf("cc-%03d", i)))
	}

	const claimants = 8
	var wg sync.WaitGroup
	var mu sync.Mutex
	claimedBy := make(map[string]int) // message ID -> number of claimants that got it

	start := make(chan struct{})
	for c := 0; c < claimants; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			<-start
			// Each claimant keeps claiming until the queue is drained.
			// ClaimBatch requires a unique token per call (the processor
			// generates a fresh one per batch); the read-back selects by
			// token, so a reused token would match earlier still-claimed rows.
			for seq := 0; ; seq++ {
				token := fmt.Sprintf("tok-%d-%d", c, seq)
				msgs, err := store.ClaimBatch(ctx, token, 5, time.Minute)
				if err != nil {
					t.Errorf("ClaimBatch failed: %v", err)
					return
				}
				if len(msgs) == 0 {
					return
				}
				mu.Lock()
				for _, m := range msgs {
					claimedBy[m.ID]++
				}
				mu.Unlock()
			}
		}(c)
	}
	close(start)
	wg.Wait()

	if len(claimedBy) != total {
		t.Errorf("Expected %d distinct messages claimed, got %d", total, len(claimedBy))
	}
	for id, n := range claimedBy {
		if n != 1 {
			t.Errorf("Message %s claimed %d times (want exactly 1)", id, n)
		}
	}
}

func TestStore_ClaimBatch_SkipsFutureAvailableAt(t *testing.T) {
	store := setupTestDB(t)
	defer cleanupTestDB(t, store)

	ctx := context.Background()

	future := newMessage("future-1")
	future.AvailableAt = time.Now().Add(time.Hour)
	mustSave(t, store, future)

	// 20 future-scheduled messages must not starve one due message.
	for i := 0; i < 20; i++ {
		m := newMessage(fmt.Sprintf("future-%02d", i))
		m.AvailableAt = time.Now().Add(time.Hour)
		mustSave(t, store, m)
	}
	mustSave(t, store, newMessage("due-1"))

	claimed, err := store.ClaimBatch(ctx, "tok-sched", 10, time.Minute)
	if err != nil {
		t.Fatalf("ClaimBatch failed: %v", err)
	}
	if len(claimed) != 1 || claimed[0].ID != "due-1" {
		t.Fatalf("Expected only [due-1], got %d messages: %v", len(claimed), ids(claimed))
	}
}

func ids(msgs []*outbox.Message) []string {
	out := make([]string, len(msgs))
	for i, m := range msgs {
		out[i] = m.ID
	}
	return out
}

func TestStore_Complete(t *testing.T) {
	store := setupTestDB(t)
	defer cleanupTestDB(t, store)

	ctx := context.Background()
	mustSave(t, store, newMessage("complete-1"))

	claimed, err := store.ClaimBatch(ctx, "tok-a", 10, time.Minute)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("Claim failed: %v (%d)", err, len(claimed))
	}

	// Wrong token must lose the claim.
	if err := store.Complete(ctx, "complete-1", "tok-wrong"); err != outbox.ErrClaimLost {
		t.Errorf("Expected ErrClaimLost for wrong token, got %v", err)
	}

	if err := store.Complete(ctx, "complete-1", "tok-a"); err != nil {
		t.Fatalf("Complete failed: %v", err)
	}

	// Completed message is never claimed again.
	claimed, err = store.ClaimBatch(ctx, "tok-b", 10, time.Minute)
	if err != nil {
		t.Fatalf("ClaimBatch failed: %v", err)
	}
	if len(claimed) != 0 {
		t.Errorf("Expected 0 claimable after Complete, got %v", ids(claimed))
	}

	// Completing again loses the claim (already processed).
	if err := store.Complete(ctx, "complete-1", "tok-a"); err != outbox.ErrClaimLost {
		t.Errorf("Expected ErrClaimLost on second Complete, got %v", err)
	}
}

func TestStore_Fail_RetryScheduling(t *testing.T) {
	store := setupTestDB(t)
	defer cleanupTestDB(t, store)

	ctx := context.Background()
	mustSave(t, store, newMessage("fail-1"))

	if _, err := store.ClaimBatch(ctx, "tok-a", 10, time.Minute); err != nil {
		t.Fatalf("Claim failed: %v", err)
	}

	retryAt := time.Now().Add(500 * time.Millisecond)
	if err := store.Fail(ctx, "fail-1", "tok-a", outbox.ErrPublisherUnavailable, retryAt, false); err != nil {
		t.Fatalf("Fail failed: %v", err)
	}

	// Not claimable before retryAt.
	claimed, err := store.ClaimBatch(ctx, "tok-b", 10, time.Minute)
	if err != nil {
		t.Fatalf("ClaimBatch failed: %v", err)
	}
	if len(claimed) != 0 {
		t.Fatalf("Expected 0 claimable before retryAt, got %v", ids(claimed))
	}

	// Claimable after retryAt, with retry_count incremented and error stored.
	deadline := time.Now().Add(3 * time.Second)
	for {
		claimed, err = store.ClaimBatch(ctx, "tok-c", 10, time.Minute)
		if err != nil {
			t.Fatalf("ClaimBatch failed: %v", err)
		}
		if len(claimed) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Message never became claimable after retryAt")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if claimed[0].RetryCount != 1 {
		t.Errorf("Expected retry_count 1, got %d", claimed[0].RetryCount)
	}
	if claimed[0].LastError == "" {
		t.Error("Expected last_error to be stored")
	}
}

func TestStore_Fail_DeadAndReplay(t *testing.T) {
	store := setupTestDB(t)
	defer cleanupTestDB(t, store)

	ctx := context.Background()
	mustSave(t, store, newMessage("dead-1"))

	if _, err := store.ClaimBatch(ctx, "tok-a", 10, time.Minute); err != nil {
		t.Fatalf("Claim failed: %v", err)
	}
	if err := store.Fail(ctx, "dead-1", "tok-a", outbox.ErrPublisherUnavailable, time.Now(), true); err != nil {
		t.Fatalf("Fail(dead) failed: %v", err)
	}

	// Dead messages are never claimed.
	claimed, err := store.ClaimBatch(ctx, "tok-b", 10, time.Minute)
	if err != nil {
		t.Fatalf("ClaimBatch failed: %v", err)
	}
	if len(claimed) != 0 {
		t.Fatalf("Expected dead message to be unclaimable, got %v", ids(claimed))
	}

	// Replay brings it back.
	if err := store.Replay(ctx, "dead-1"); err != nil {
		t.Fatalf("Replay failed: %v", err)
	}
	claimed, err = store.ClaimBatch(ctx, "tok-c", 10, time.Minute)
	if err != nil {
		t.Fatalf("ClaimBatch failed: %v", err)
	}
	if len(claimed) != 1 || claimed[0].ID != "dead-1" {
		t.Fatalf("Expected [dead-1] after Replay, got %v", ids(claimed))
	}

	// Replay of a non-dead message is a not-found.
	if err := store.Replay(ctx, "dead-1"); err != outbox.ErrMessageNotFound {
		t.Errorf("Expected ErrMessageNotFound replaying a processing message, got %v", err)
	}
}

func TestStore_ClaimBatch_StaleLease(t *testing.T) {
	store := setupTestDB(t)
	defer cleanupTestDB(t, store)

	ctx := context.Background()
	mustSave(t, store, newMessage("stale-1"))

	lease := 300 * time.Millisecond
	claimed, err := store.ClaimBatch(ctx, "tok-a", 10, lease)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("Claim failed: %v (%d)", err, len(claimed))
	}

	// Within the lease, another claimant gets nothing.
	claimed, err = store.ClaimBatch(ctx, "tok-b", 10, lease)
	if err != nil {
		t.Fatalf("ClaimBatch failed: %v", err)
	}
	if len(claimed) != 0 {
		t.Fatalf("Expected 0 claims within lease, got %v", ids(claimed))
	}

	// After the lease expires, the message is reclaimed by a new token.
	deadline := time.Now().Add(3 * time.Second)
	for {
		claimed, err = store.ClaimBatch(ctx, "tok-b", 10, lease)
		if err != nil {
			t.Fatalf("ClaimBatch failed: %v", err)
		}
		if len(claimed) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Stale claim was never reclaimed after lease expiry")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// The original owner's completion now loses the claim; the new owner's succeeds.
	if err := store.Complete(ctx, "stale-1", "tok-a"); err != outbox.ErrClaimLost {
		t.Errorf("Expected ErrClaimLost for stale owner, got %v", err)
	}
	if err := store.Complete(ctx, "stale-1", "tok-b"); err != nil {
		t.Errorf("Expected new owner to complete, got %v", err)
	}
}

func TestStore_DeleteOlderThan(t *testing.T) {
	store := setupTestDB(t)
	defer cleanupTestDB(t, store)

	ctx := context.Background()
	mustSave(t, store, newMessage("old-1"))
	mustSave(t, store, newMessage("new-1"))

	if _, err := store.ClaimBatch(ctx, "tok-a", 10, time.Minute); err != nil {
		t.Fatalf("Claim failed: %v", err)
	}
	if err := store.Complete(ctx, "old-1", "tok-a"); err != nil {
		t.Fatalf("Complete failed: %v", err)
	}
	if err := store.Complete(ctx, "new-1", "tok-a"); err != nil {
		t.Fatalf("Complete failed: %v", err)
	}

	// Backdate old-1 beyond the cutoff directly.
	if _, err := store.db.ExecContext(ctx,
		"UPDATE outbox_test SET processed_at = ? WHERE id = ?",
		time.Now().Add(-2*time.Hour), "old-1"); err != nil {
		t.Fatalf("Backdate failed: %v", err)
	}

	if err := store.DeleteOlderThan(ctx, time.Hour); err != nil {
		t.Fatalf("DeleteOlderThan failed: %v", err)
	}

	var oldCount, newCount int
	if err := store.db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM outbox_test WHERE id = 'old-1'").Scan(&oldCount); err != nil {
		t.Fatalf("Count failed: %v", err)
	}
	if err := store.db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM outbox_test WHERE id = 'new-1'").Scan(&newCount); err != nil {
		t.Fatalf("Count failed: %v", err)
	}
	if oldCount != 0 {
		t.Error("Expected old processed message to be deleted")
	}
	if newCount != 1 {
		t.Error("Expected recent processed message to be retained")
	}
}
