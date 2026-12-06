package processor

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/navid/outbox-go"
)

// Processor handles background processing of outbox messages
type Processor struct {
	store     outbox.Store
	publisher outbox.Publisher
	config    *outbox.Config
	logger    Logger
	metrics   outbox.Metrics
	stopCh    chan struct{}
	wg        sync.WaitGroup
	mu        sync.Mutex
	running   bool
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

// NewProcessor creates a new outbox processor
func NewProcessor(store outbox.Store, publisher outbox.Publisher, config *outbox.Config) *Processor {
	if config == nil {
		config = outbox.DefaultConfig()
	}

	return &Processor{
		store:     store,
		publisher: publisher,
		config:    config,
		logger:    &DefaultLogger{},
		metrics:   &outbox.NopMetrics{},
		stopCh:    make(chan struct{}),
	}
}

// SetMetrics sets a custom metrics collector
func (p *Processor) SetMetrics(metrics outbox.Metrics) {
	if metrics != nil {
		p.metrics = metrics
	} else {
		p.metrics = &outbox.NopMetrics{}
	}
}

// SetLogger sets a custom logger
func (p *Processor) SetLogger(logger Logger) {
	p.logger = logger
}

// Start starts the processor
func (p *Processor) Start(ctx context.Context) error {
	p.mu.Lock()
	if p.running {
		p.mu.Unlock()
		return fmt.Errorf("processor already running")
	}
	p.running = true
	p.mu.Unlock()

	p.logger.Info("Starting outbox processor with %d workers", p.config.Workers)

	// Start worker goroutines
	for i := 0; i < p.config.Workers; i++ {
		p.wg.Add(1)
		go p.processLoop(ctx, i)
	}

	// Start cleanup goroutine
	if p.config.CleanupInterval > 0 {
		p.wg.Add(1)
		go p.cleanupLoop(ctx)
	}

	return nil
}

// Stop stops the processor gracefully
func (p *Processor) Stop() error {
	p.mu.Lock()
	if !p.running {
		p.mu.Unlock()
		return nil
	}
	p.running = false
	p.mu.Unlock()

	p.logger.Info("Stopping outbox processor...")
	close(p.stopCh)
	p.wg.Wait()
	p.logger.Info("Outbox processor stopped")
	return nil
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
			if err := p.processBatch(ctx, workerID); err != nil {
				p.logger.Error("Worker %d: error processing batch: %v", workerID, err)
			}
		}
	}
}

func (p *Processor) processBatch(ctx context.Context, workerID int) error {
	// Get pending messages
	messages, err := p.store.GetPending(ctx, p.config.BatchSize)
	if err != nil {
		return fmt.Errorf("failed to get pending messages: %w", err)
	}

	if len(messages) == 0 {
		return nil
	}

	p.logger.Debug("Worker %d: Processing batch of %d messages", workerID, len(messages))

	// Process each message
	for _, msg := range messages {
		if err := p.processMessage(ctx, workerID, msg); err != nil {
			p.logger.Error("Worker %d: Failed to process message %s: %v", workerID, msg.ID, err)
		}
	}

	return nil
}

func (p *Processor) processMessage(ctx context.Context, workerID int, msg *outbox.Message) error {
	// Check if message is scheduled for the future
	if msg.ScheduledAt != nil && msg.ScheduledAt.After(time.Now()) {
		return nil
	}

	// Check if max retries exceeded
	if msg.RetryCount >= p.config.MaxRetries {
		p.logger.Error("Message %s exceeded max retries (%d), skipping", msg.ID, p.config.MaxRetries)
		return nil
	}

	// Check if we need to delay retry
	if msg.Status == outbox.MessageStatusFailed && msg.RetryCount > 0 {
		// Simple linear backoff
		delay := p.config.RetryDelay * time.Duration(msg.RetryCount)
		if time.Since(msg.CreatedAt) < delay {
			return nil
		}
	}

	// Mark as processing
	if err := p.store.MarkAsProcessing(ctx, msg.ID); err != nil {
		return fmt.Errorf("failed to mark as processing: %w", err)
	}

	// Publish message
	if err := p.publisher.Publish(ctx, msg); err != nil {
		// Record failed metric with worker ID
		p.metrics.RecordFailed(workerID, err)
		// Mark as failed
		if markErr := p.store.MarkAsFailed(ctx, msg.ID, err); markErr != nil {
			p.logger.Error("Failed to mark message %s as failed: %v", msg.ID, markErr)
		}
		// Record retry metric for failed messages
		p.metrics.RecordRetry()
		return fmt.Errorf("failed to publish message: %w", err)
	}

	// Record published metric
	p.metrics.RecordPublished()

	// Mark as processed
	if err := p.store.MarkAsProcessed(ctx, msg.ID); err != nil {
		return fmt.Errorf("failed to mark as processed: %w", err)
	}

	// Record processed metric with worker ID
	p.metrics.RecordProcessed(workerID)

	p.logger.Debug("Successfully processed message %s (type: %s)", msg.ID, msg.EventType)
	return nil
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
			if err := p.cleanup(ctx); err != nil {
				p.logger.Error("Error during cleanup: %v", err)
			}
		}
	}
}

func (p *Processor) cleanup(ctx context.Context) error {
	if p.config.CleanupAfter <= 0 {
		return nil
	}

	p.logger.Debug("Running cleanup for messages older than %s", p.config.CleanupAfter)

	if err := p.store.DeleteOlderThan(ctx, p.config.CleanupAfter); err != nil {
		return fmt.Errorf("failed to delete old messages: %w", err)
	}

	p.logger.Debug("Cleanup completed")
	return nil
}
