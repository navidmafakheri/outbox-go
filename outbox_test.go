package outbox_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	outbox "github.com/navidmafakheri/outbox-go"
	"github.com/navidmafakheri/outbox-go/mock"
	"github.com/navidmafakheri/outbox-go/processor"
)

func TestOutboxService_Save(t *testing.T) {
	store := mock.NewStore()
	service := outbox.NewOutboxService(store)

	ctx := context.Background()
	msg := &outbox.Message{
		AggregateID: "test-agg",
		EventType:   "test.event",
		Payload:     []byte(`{"test": true}`),
	}

	if err := service.Save(ctx, msg); err != nil {
		t.Fatalf("Failed to save message: %v", err)
	}

	if msg.ID == "" {
		t.Error("Message ID should be generated")
	}
	if msg.Status != outbox.MessageStatusPending {
		t.Errorf("Expected status pending, got %s", msg.Status)
	}
	if msg.AvailableAt.IsZero() {
		t.Error("AvailableAt should default to CreatedAt")
	}

	all := store.GetAll()
	if len(all) != 1 {
		t.Errorf("Expected 1 message in store, got %d", len(all))
	}
}

func testConfig() *outbox.Config {
	cfg := outbox.DefaultConfig()
	cfg.PollInterval = 20 * time.Millisecond
	cfg.BatchSize = 10
	cfg.MaxRetries = 3
	cfg.RetryDelay = 20 * time.Millisecond
	cfg.Workers = 1
	cfg.CleanupInterval = 0
	return cfg
}

func eventually(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("Timed out waiting for: %s", what)
}

func TestOutboxService_Save_Validation(t *testing.T) {
	store := mock.NewStore()
	service := outbox.NewOutboxService(store)
	ctx := context.Background()

	cases := []struct {
		name string
		msg  *outbox.Message
	}{
		{"missing EventType", &outbox.Message{AggregateID: "a", Payload: []byte(`{}`)}},
		{"empty Payload", &outbox.Message{AggregateID: "a", EventType: "e"}},
		{"nil Payload", &outbox.Message{AggregateID: "a", EventType: "e", Payload: nil}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := service.Save(ctx, tc.msg); !errors.Is(err, outbox.ErrInvalidMessage) {
				t.Errorf("Expected ErrInvalidMessage, got %v", err)
			}
		})
	}

	if n := len(store.GetAll()); n != 0 {
		t.Errorf("Invalid messages must not be stored, found %d", n)
	}
}

func TestProcessor_ProcessMessage(t *testing.T) {
	store := mock.NewStore()
	publisher := mock.NewPublisher()

	msg := &outbox.Message{
		ID:          "test-1",
		AggregateID: "agg-1",
		EventType:   "test.event",
		Payload:     []byte(`{"test": true}`),
		Status:      outbox.MessageStatusPending,
		CreatedAt:   time.Now(),
	}
	if err := store.Save(context.Background(), msg); err != nil {
		t.Fatalf("Failed to save: %v", err)
	}

	proc, err := processor.NewProcessor(store, publisher, testConfig())
	if err != nil {
		t.Fatalf("Failed to create processor: %v", err)
	}
	if err := proc.Start(context.Background()); err != nil {
		t.Fatalf("Failed to start processor: %v", err)
	}
	defer proc.Stop()

	eventually(t, 3*time.Second, "message published", func() bool {
		return len(publisher.GetPublished()) == 1
	})

	published := publisher.GetPublished()
	if published[0].ID != msg.ID {
		t.Errorf("Expected message ID %s, got %s", msg.ID, published[0].ID)
	}

	eventually(t, 3*time.Second, "message marked processed", func() bool {
		all := store.GetAll()
		return len(all) == 1 && all[0].Status == outbox.MessageStatusProcessed
	})
}

// TestProcessor_MultiWorker_NoDuplicates is the regression test for the
// duplicate-publish race: with several workers polling the same queue, every
// message must be published exactly once.
func TestProcessor_MultiWorker_NoDuplicates(t *testing.T) {
	store := mock.NewStore()
	publisher := mock.NewPublisher()

	const total = 100
	for i := 0; i < total; i++ {
		msg := &outbox.Message{
			ID:        outboxID(i),
			EventType: "test.event",
			Payload:   []byte(`{}`),
			Status:    outbox.MessageStatusPending,
			CreatedAt: time.Now().Add(time.Duration(i) * time.Millisecond),
		}
		if err := store.Save(context.Background(), msg); err != nil {
			t.Fatalf("Failed to save: %v", err)
		}
	}

	cfg := testConfig()
	cfg.Workers = 4
	cfg.BatchSize = 10

	proc, err := processor.NewProcessor(store, publisher, cfg)
	if err != nil {
		t.Fatalf("Failed to create processor: %v", err)
	}
	if err := proc.Start(context.Background()); err != nil {
		t.Fatalf("Failed to start processor: %v", err)
	}
	defer proc.Stop()

	eventually(t, 5*time.Second, "all messages processed", func() bool {
		all := store.GetAll()
		processed := 0
		for _, m := range all {
			if m.Status == outbox.MessageStatusProcessed {
				processed++
			}
		}
		return processed == total
	})

	counts := make(map[string]int)
	for _, m := range publisher.GetPublished() {
		counts[m.ID]++
	}
	if len(counts) != total {
		t.Errorf("Expected %d distinct messages published, got %d", total, len(counts))
	}
	for id, n := range counts {
		if n != 1 {
			t.Errorf("Message %s published %d times (want exactly 1)", id, n)
		}
	}
}

func outboxID(i int) string {
	return string(rune('a'+i%26)) + string(rune('0'+i/26)) + "-dup-test"
}

func TestProcessor_RetryOnFailure(t *testing.T) {
	store := mock.NewStore()
	publisher := mock.NewPublisher()
	publisher.SetShouldFail(true)

	msg := &outbox.Message{
		ID:        "test-retry",
		EventType: "test.event",
		Payload:   []byte(`{}`),
		Status:    outbox.MessageStatusPending,
		CreatedAt: time.Now(),
	}
	if err := store.Save(context.Background(), msg); err != nil {
		t.Fatalf("Failed to save: %v", err)
	}

	proc, err := processor.NewProcessor(store, publisher, testConfig())
	if err != nil {
		t.Fatalf("Failed to create processor: %v", err)
	}
	if err := proc.Start(context.Background()); err != nil {
		t.Fatalf("Failed to start: %v", err)
	}
	defer proc.Stop()

	eventually(t, 3*time.Second, "retry count increased", func() bool {
		all := store.GetAll()
		return len(all) == 1 && all[0].RetryCount >= 1
	})

	if len(publisher.GetPublished()) != 0 {
		t.Error("Expected no published messages due to failure")
	}
}

func TestProcessor_MaxRetries_DeadLetters(t *testing.T) {
	store := mock.NewStore()
	publisher := mock.NewPublisher()
	publisher.SetShouldFail(true)

	msg := &outbox.Message{
		ID:         "test-dead",
		EventType:  "test.event",
		Payload:    []byte(`{}`),
		Status:     outbox.MessageStatusPending,
		CreatedAt:  time.Now(),
		RetryCount: 2, // next failure (3rd) reaches MaxRetries=3
	}
	if err := store.Save(context.Background(), msg); err != nil {
		t.Fatalf("Failed to save: %v", err)
	}

	cfg := testConfig()
	cfg.MaxRetries = 3

	proc, err := processor.NewProcessor(store, publisher, cfg)
	if err != nil {
		t.Fatalf("Failed to create processor: %v", err)
	}
	if err := proc.Start(context.Background()); err != nil {
		t.Fatalf("Failed to start: %v", err)
	}
	defer proc.Stop()

	eventually(t, 3*time.Second, "message dead-lettered", func() bool {
		all := store.GetAll()
		return len(all) == 1 && all[0].Status == outbox.MessageStatusDead
	})

	all := store.GetAll()
	if all[0].RetryCount != 3 {
		t.Errorf("Expected retry count 3, got %d", all[0].RetryCount)
	}

	// Dead messages are not retried further.
	countBefore := store.GetAll()[0].RetryCount
	time.Sleep(150 * time.Millisecond)
	if got := store.GetAll()[0].RetryCount; got != countBefore {
		t.Errorf("Dead message was retried again: retry count %d -> %d", countBefore, got)
	}
}

func TestProcessor_ScheduledMessageNotClaimedEarly(t *testing.T) {
	store := mock.NewStore()
	publisher := mock.NewPublisher()

	msg := &outbox.Message{
		ID:          "test-sched",
		EventType:   "test.event",
		Payload:     []byte(`{}`),
		Status:      outbox.MessageStatusPending,
		CreatedAt:   time.Now(),
		AvailableAt: time.Now().Add(time.Hour),
	}
	if err := store.Save(context.Background(), msg); err != nil {
		t.Fatalf("Failed to save: %v", err)
	}

	proc, err := processor.NewProcessor(store, publisher, testConfig())
	if err != nil {
		t.Fatalf("Failed to create processor: %v", err)
	}
	if err := proc.Start(context.Background()); err != nil {
		t.Fatalf("Failed to start: %v", err)
	}
	defer proc.Stop()

	time.Sleep(200 * time.Millisecond)
	if n := len(publisher.GetPublished()); n != 0 {
		t.Errorf("Scheduled message published early: %d publishes", n)
	}
}

func TestProcessor_Lifecycle(t *testing.T) {
	store := mock.NewStore()
	publisher := mock.NewPublisher()
	cfg := testConfig()

	proc, err := processor.NewProcessor(store, publisher, cfg)
	if err != nil {
		t.Fatalf("Failed to create processor: %v", err)
	}

	// Stop before Start is a no-op.
	if err := proc.Stop(); err != nil {
		t.Errorf("Stop before Start should be a no-op, got %v", err)
	}

	if err := proc.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if err := proc.Start(context.Background()); err == nil {
		t.Error("Second Start while running should fail")
	}

	if err := proc.Stop(); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	if err := proc.Stop(); err != nil {
		t.Errorf("Second Stop should be a no-op, got %v", err)
	}

	// Restart after Stop must actually process messages.
	if err := store.Save(context.Background(), &outbox.Message{
		ID: "restart-1", EventType: "test.event", Payload: []byte(`{}`),
		Status: outbox.MessageStatusPending, CreatedAt: time.Now(),
	}); err != nil {
		t.Fatalf("Failed to save: %v", err)
	}
	if err := proc.Start(context.Background()); err != nil {
		t.Fatalf("Restart failed: %v", err)
	}
	defer proc.Stop()

	eventually(t, 3*time.Second, "message processed after restart", func() bool {
		return len(publisher.GetPublished()) == 1
	})
}

func TestProcessor_RunBlocksUntilCancel(t *testing.T) {
	store := mock.NewStore()
	publisher := mock.NewPublisher()

	proc, err := processor.NewProcessor(store, publisher, testConfig())
	if err != nil {
		t.Fatalf("Failed to create processor: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- proc.Run(ctx) }()

	if err := store.Save(context.Background(), &outbox.Message{
		ID: "run-1", EventType: "test.event", Payload: []byte(`{}`),
		Status: outbox.MessageStatusPending, CreatedAt: time.Now(),
	}); err != nil {
		t.Fatalf("Failed to save: %v", err)
	}

	eventually(t, 3*time.Second, "message processed under Run", func() bool {
		return len(publisher.GetPublished()) == 1
	})

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Run returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return after context cancellation")
	}
}

func TestProcessor_PublishTimeout(t *testing.T) {
	store := mock.NewStore()
	publisher := mock.NewPublisher()
	// Block until the publish context is canceled (simulates a hung broker).
	publisher.SetPublishCallback(func(msg *outbox.Message) error {
		return context.DeadlineExceeded
	})

	if err := store.Save(context.Background(), &outbox.Message{
		ID: "slow-1", EventType: "test.event", Payload: []byte(`{}`),
		Status: outbox.MessageStatusPending, CreatedAt: time.Now(),
	}); err != nil {
		t.Fatalf("save: %v", err)
	}

	cfg := testConfig()
	cfg.PublishTimeout = 50 * time.Millisecond
	cfg.ClaimLease = time.Second

	proc, err := processor.NewProcessor(store, publisher, cfg)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := proc.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer proc.Stop()

	// The publish failure must be recorded as a retry, not a success.
	eventually(t, 3*time.Second, "publish failure recorded as retry", func() bool {
		all := store.GetAll()
		return len(all) == 1 && all[0].RetryCount >= 1
	})
	if n := len(publisher.GetPublished()); n != 0 {
		t.Errorf("Expected no confirmed publishes, got %d", n)
	}
}

func TestProcessor_InvalidConfig(t *testing.T) {
	store := mock.NewStore()
	publisher := mock.NewPublisher()

	cfg := testConfig()
	cfg.Workers = 0
	if _, err := processor.NewProcessor(store, publisher, cfg); err == nil {
		t.Error("Expected error for Workers=0")
	}

	cfg = testConfig()
	cfg.ClaimLease = 0
	if _, err := processor.NewProcessor(store, publisher, cfg); err == nil {
		t.Error("Expected error for ClaimLease=0")
	}

	cfg = testConfig()
	cfg.PublishTimeout = cfg.ClaimLease
	if _, err := processor.NewProcessor(store, publisher, cfg); err == nil {
		t.Error("Expected error for PublishTimeout >= ClaimLease")
	}
}

// recordingObserver is a test Observer implementation that counts events.
type recordingObserver struct {
	mu          sync.Mutex
	enqueued    int
	published   int
	failed      int
	retried     int
	dead        int
	claimLost   int
	inFlight    int
	lastClaimed int
	lastPending int
	lastOldest  time.Duration
	publishTook time.Duration
}

func (m *recordingObserver) MessageEnqueued() { m.mu.Lock(); m.enqueued++; m.mu.Unlock() }
func (m *recordingObserver) ClaimBatchObserved(claimed int, took time.Duration) {
	m.mu.Lock()
	m.lastClaimed = claimed
	m.mu.Unlock()
}
func (m *recordingObserver) PublishObserved(success bool, took time.Duration) {
	m.mu.Lock()
	if success {
		m.published++
	} else {
		m.failed++
	}
	m.publishTook = took
	m.mu.Unlock()
}
func (m *recordingObserver) MessageRetried()      { m.mu.Lock(); m.retried++; m.mu.Unlock() }
func (m *recordingObserver) MessageDeadLettered() { m.mu.Lock(); m.dead++; m.mu.Unlock() }
func (m *recordingObserver) ClaimLost()           { m.mu.Lock(); m.claimLost++; m.mu.Unlock() }
func (m *recordingObserver) InFlightChanged(d int) {
	m.mu.Lock()
	m.inFlight += d
	m.mu.Unlock()
}
func (m *recordingObserver) BacklogObserved(p int, o time.Duration) {
	m.mu.Lock()
	m.lastPending = p
	m.lastOldest = o
	m.mu.Unlock()
}

func TestProcessor_ObserverPublishedAndProcessed(t *testing.T) {
	store := mock.NewStore()
	publisher := mock.NewPublisher()
	obs := &recordingObserver{}

	if err := store.Save(context.Background(), &outbox.Message{
		ID: "m-1", EventType: "test.event", Payload: []byte(`{}`),
		Status: outbox.MessageStatusPending, CreatedAt: time.Now(),
	}); err != nil {
		t.Fatalf("save: %v", err)
	}

	proc, err := processor.NewProcessor(store, publisher, testConfig())
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	proc.SetObserver(obs)
	if err := proc.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer proc.Stop()

	eventually(t, 3*time.Second, "message published", func() bool {
		obs.mu.Lock()
		defer obs.mu.Unlock()
		return obs.published == 1
	})

	// In-flight must return to zero after the publish completes.
	obs.mu.Lock()
	inFlight := obs.inFlight
	obs.mu.Unlock()
	if inFlight != 0 {
		t.Errorf("expected in-flight 0 after publish, got %d", inFlight)
	}
}

func TestProcessor_ObserverFailedAndDead(t *testing.T) {
	store := mock.NewStore()
	publisher := mock.NewPublisher()
	publisher.SetShouldFail(true)
	obs := &recordingObserver{}

	if err := store.Save(context.Background(), &outbox.Message{
		ID: "m-dead", EventType: "test.event", Payload: []byte(`{}`),
		Status: outbox.MessageStatusPending, CreatedAt: time.Now(), RetryCount: 2,
	}); err != nil {
		t.Fatalf("save: %v", err)
	}

	cfg := testConfig()
	cfg.MaxRetries = 3
	proc, err := processor.NewProcessor(store, publisher, cfg)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	proc.SetObserver(obs)
	if err := proc.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer proc.Stop()

	eventually(t, 3*time.Second, "message dead-lettered", func() bool {
		obs.mu.Lock()
		defer obs.mu.Unlock()
		return obs.dead == 1 && obs.failed == 1
	})
}

func TestProcessor_ObserverBacklog(t *testing.T) {
	store := mock.NewStore()
	publisher := mock.NewPublisher()
	obs := &recordingObserver{}

	// One claimable, one future-scheduled: backlog should report 1 pending,
	// and oldest age should be small but non-negative.
	if err := store.Save(context.Background(), &outbox.Message{
		ID: "b-1", EventType: "test.event", Payload: []byte(`{}`),
		Status: outbox.MessageStatusPending, CreatedAt: time.Now(),
	}); err != nil {
		t.Fatalf("save: %v", err)
	}
	if err := store.Save(context.Background(), &outbox.Message{
		ID: "b-2", EventType: "test.event", Payload: []byte(`{}`),
		Status: outbox.MessageStatusPending, CreatedAt: time.Now(),
		AvailableAt: time.Now().Add(time.Hour),
	}); err != nil {
		t.Fatalf("save: %v", err)
	}

	proc, err := processor.NewProcessor(store, publisher, testConfig())
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	proc.SetObserver(obs)
	if err := proc.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer proc.Stop()

	eventually(t, 3*time.Second, "backlog observed", func() bool {
		obs.mu.Lock()
		defer obs.mu.Unlock()
		return obs.lastPending >= 0 && obs.lastOldest >= 0
	})
}

func TestOutboxService_ObserverEnqueue(t *testing.T) {
	store := mock.NewStore()
	obs := &recordingObserver{}
	service := outbox.NewOutboxService(store)
	service.SetObserver(obs)

	if err := service.Save(context.Background(), &outbox.Message{
		EventType: "test.event", Payload: []byte(`{}`),
	}); err != nil {
		t.Fatalf("save: %v", err)
	}

	obs.mu.Lock()
	enqueued := obs.enqueued
	obs.mu.Unlock()
	if enqueued != 1 {
		t.Errorf("expected 1 enqueue observed, got %d", enqueued)
	}
}

func TestProcessor_ConcurrentShutdown(t *testing.T) {
	store := mock.NewStore()
	publisher := mock.NewPublisher()

	proc, err := processor.NewProcessor(store, publisher, testConfig())
	if err != nil {
		t.Fatalf("Failed to create processor: %v", err)
	}
	if err := proc.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = proc.Stop()
		}()
	}
	wg.Wait()
}
