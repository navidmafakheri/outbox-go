package processor

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"

	"github.com/navidmafakheri/outbox-go"
)

// Processor handles background processing of outbox messages
type Processor struct {
	store     outbox.Store
	publisher outbox.Publisher
	config    *outbox.Config
	logger    Logger
	observer  outbox.Observer

	mu      sync.Mutex
	running bool
	stopCh  chan struct{}
	wg      sync.WaitGroup
}

// Logger is a simple logging interface
type Logger interface {
	Info(msg string, args ...interface{})
	Error(msg string, args ...interface{})
	Debug(msg string, args ...interface{})
}

// DefaultLogger is a default logger implementation
type DefaultLogger struct{}

func (l *DefaultLogger) Info(msg string, args ...interface{}) {
	log.Printf("[INFO] "+msg, args...)
}

func (l *DefaultLogger) Error(msg string, args ...interface{}) {
	log.Printf("[ERROR] "+msg, args...)
}

func (l *DefaultLogger) Debug(msg string, args ...interface{}) {
	log.Printf("[DEBUG] "+msg, args...)
}

// NewProcessor creates a new outbox processor. A nil config uses
// DefaultConfig. The configuration is validated.
func NewProcessor(store outbox.Store, publisher outbox.Publisher, config *outbox.Config) (*Processor, error) {
	if config == nil {
		config = outbox.DefaultConfig()
	}
	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %v", outbox.ErrInvalidConfig, err)
	}

	return &Processor{
		store:     store,
		publisher: publisher,
		config:    config,
		logger:    &DefaultLogger{},
		observer:  outbox.NopObserver{},
	}, nil
}

// SetObserver sets a custom observability sink (e.g. a Prometheus adapter).
// A nil observer resets to the no-op default.
func (p *Processor) SetObserver(observer outbox.Observer) {
	if observer != nil {
		p.observer = observer
	} else {
		p.observer = outbox.NopObserver{}
	}
}

// SetLogger sets a custom logger
func (p *Processor) SetLogger(logger Logger) {
	p.logger = logger
}

// Start starts the processor. It is safe to call Start again after a
// previous Stop; calling Start while running returns an error.
func (p *Processor) Start(ctx context.Context) error {
	p.mu.Lock()
	if p.running {
		p.mu.Unlock()
		return fmt.Errorf("processor already running")
	}
	p.running = true
	p.stopCh = make(chan struct{})
	p.mu.Unlock()

	p.logger.Info("Starting outbox processor with %d workers", p.config.Workers)

	for i := 0; i < p.config.Workers; i++ {
		p.wg.Add(1)
		go p.processLoop(ctx, i)
	}

	if p.config.CleanupInterval > 0 {
		p.wg.Add(1)
		go p.cleanupLoop(ctx)
	}

	return nil
}

// Stop stops the processor gracefully. It is idempotent: calling Stop when
// the processor is not running is a no-op. Workers finish the message they
// are currently processing before exiting.
func (p *Processor) Stop() error {
	p.mu.Lock()
	if !p.running {
		p.mu.Unlock()
		return nil
	}
	p.running = false
	stopCh := p.stopCh
	p.mu.Unlock()

	p.logger.Info("Stopping outbox processor...")
	close(stopCh)
	p.wg.Wait()
	p.logger.Info("Outbox processor stopped")
	return nil
}

// Run starts the processor and blocks until ctx is canceled, then stops it.
func (p *Processor) Run(ctx context.Context) error {
	if err := p.Start(ctx); err != nil {
		return err
	}
	<-ctx.Done()
	return p.Stop()
}

func (p *Processor) processLoop(ctx context.Context, workerID int) {
	defer p.wg.Done()

	ticker := time.NewTicker(p.config.PollInterval)
	defer ticker.Stop()

	p.logger.Debug("Worker %d started", workerID)

	for {
		select {
		case <-ctx.Done():
			p.logger.Debug("Worker %d stopping due to context cancellation", workerID)
			return
		case <-p.stopCh:
			p.logger.Debug("Worker %d stopping", workerID)
			return
		case <-ticker.C:
			if err := p.processBatch(ctx, workerID); err != nil && !errors.Is(err, context.Canceled) {
				p.logger.Error("Worker %d: error processing batch: %v", workerID, err)
			}
		}
	}
}

func (p *Processor) processBatch(ctx context.Context, workerID int) error {
	// A unique token per claim: only this worker can complete or fail the
	// messages it returns, and a stale token's updates are rejected.
	token := fmt.Sprintf("w%d-%s", workerID, newToken())

	claimStart := time.Now()
	messages, err := p.store.ClaimBatch(ctx, token, p.config.BatchSize, p.config.ClaimLease)
	p.observer.ClaimBatchObserved(len(messages), time.Since(claimStart))
	if err != nil {
		return fmt.Errorf("failed to claim messages: %w", err)
	}
	if len(messages) == 0 {
		p.observeBacklog(ctx)
		return nil
	}

	p.logger.Debug("Worker %d: claimed batch of %d messages", workerID, len(messages))

	for _, msg := range messages {
		if err := p.processMessage(ctx, workerID, token, msg); err != nil {
			p.logger.Error("Worker %d: failed to process message %s: %v", workerID, msg.ID, err)
		}
	}

	return nil
}

// observeBacklog reports the claimable backlog and oldest-message age.
func (p *Processor) observeBacklog(ctx context.Context) {
	pending, oldest, err := p.store.Backlog(ctx)
	if err != nil {
		p.logger.Debug("Failed to observe backlog: %v", err)
		return
	}
	p.observer.BacklogObserved(pending, oldest)
}

func (p *Processor) processMessage(ctx context.Context, workerID int, token string, msg *outbox.Message) error {
	// Bound the publish so a hung broker can't stall the worker past the
	// claim lease. The timeout is independent of the worker's ctx, which may
	// be canceled at shutdown while we still want the attempt to finish.
	pubCtx, cancel := context.WithTimeout(context.Background(), p.config.PublishTimeout)
	defer cancel()

	p.observer.InFlightChanged(1)
	publishStart := time.Now()
	err := p.publisher.Publish(pubCtx, msg)
	p.observer.InFlightChanged(-1)
	p.observer.PublishObserved(err == nil, time.Since(publishStart))

	if err != nil {
		retryCount := msg.RetryCount + 1
		dead := retryCount >= p.config.MaxRetries
		retryAt := time.Now().Add(backoff(p.config.RetryDelay, retryCount))

		if markErr := p.store.Fail(ctx, msg.ID, token, err, retryAt, dead); markErr != nil {
			if errors.Is(markErr, outbox.ErrClaimLost) {
				p.observer.ClaimLost()
				p.logger.Info("Message %s: claim lost while recording failure (reclaimed elsewhere)", msg.ID)
			} else {
				p.logger.Error("Failed to mark message %s as failed: %v", msg.ID, markErr)
			}
		}
		if dead {
			p.observer.MessageDeadLettered()
			p.logger.Error("Message %s exceeded max retries (%d), moved to dead", msg.ID, p.config.MaxRetries)
		} else {
			p.observer.MessageRetried()
		}
		return fmt.Errorf("failed to publish message: %w", err)
	}

	if err := p.store.Complete(ctx, msg.ID, token); err != nil {
		if errors.Is(err, outbox.ErrClaimLost) {
			// Published, but the claim expired and another worker reclaimed
			// the message: it will be published again (at-least-once).
			p.observer.ClaimLost()
			p.logger.Info("Message %s: published but claim lost before completion (duplicate possible)", msg.ID)
			return nil
		}
		return fmt.Errorf("failed to mark as processed: %w", err)
	}

	p.logger.Debug("Successfully processed message %s (type: %s)", msg.ID, msg.EventType)
	return nil
}

// backoff returns the delay before the next retry using exponential backoff
// with full jitter: a random duration in [0, min(cap, base * 2^(retry-1))].
// Full jitter spreads retries out so a recovering broker is not hit by every
// failed worker at the same instant (thundering herd).
func backoff(base time.Duration, retryCount int) time.Duration {
	const maxBackoff = 15 * time.Minute
	ceiling := base
	for i := 1; i < retryCount; i++ {
		ceiling *= 2
		if ceiling >= maxBackoff {
			ceiling = maxBackoff
			break
		}
	}
	if ceiling <= 0 {
		return 0
	}
	// math/rand is sufficient here: jitter is not security-sensitive.
	return time.Duration(rand.Int63n(int64(ceiling)))
}

func (p *Processor) cleanupLoop(ctx context.Context) {
	defer p.wg.Done()

	ticker := time.NewTicker(p.config.CleanupInterval)
	defer ticker.Stop()

	p.logger.Debug("Cleanup goroutine started")

	for {
		select {
		case <-ctx.Done():
			p.logger.Debug("Cleanup goroutine stopping due to context cancellation")
			return
		case <-p.stopCh:
			p.logger.Debug("Cleanup goroutine stopping")
			return
		case <-ticker.C:
			if p.config.CleanupAfter <= 0 {
				continue
			}
			if err := p.store.DeleteOlderThan(ctx, p.config.CleanupAfter); err != nil {
				p.logger.Error("Error during cleanup: %v", err)
			}
		}
	}
}
