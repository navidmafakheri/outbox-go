package outbox

import "time"

// Config holds the configuration for the outbox processor
type Config struct {
	// PollInterval is the interval between polling for new messages
	PollInterval time.Duration

	// BatchSize is the number of messages to process in each batch
	BatchSize int

	// MaxRetries is the maximum number of retries for a failed message
	MaxRetries int

	// RetryDelay is the delay between retries
	RetryDelay time.Duration

	// CleanupInterval is the interval between cleanup operations
	CleanupInterval time.Duration

	// CleanupAfter is the duration after which processed messages are deleted
	CleanupAfter time.Duration

	// Workers is the number of concurrent workers
	Workers int
}

// DefaultConfig returns a default configuration
func DefaultConfig() *Config {
	return &Config{
		PollInterval:    1 * time.Second,
		BatchSize:       100,
		MaxRetries:      3,
		RetryDelay:      5 * time.Second,
		CleanupInterval: 1 * time.Hour,
		CleanupAfter:    24 * time.Hour,
		Workers:         1,
	}
}

// Validate validates the configuration
func (c *Config) Validate() error {
	if c.PollInterval <= 0 {
		return ErrInvalidMessage
	}
	if c.BatchSize <= 0 {
		return ErrInvalidMessage
	}
	if c.MaxRetries < 0 {
		return ErrInvalidMessage
	}
	if c.Workers <= 0 {
		return ErrInvalidMessage
	}
	return nil
}
