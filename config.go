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

	// ClaimLease is how long a claimed message may go without completion
	// before another worker may reclaim it (crash recovery). Must exceed
	// the worst-case publish duration.
	ClaimLease time.Duration

	// PublishTimeout bounds a single publish attempt. A publish that exceeds
	// it is treated as a failure and retried. Must be less than ClaimLease so
	// a slow publish does not let the claim expire mid-flight.
	PublishTimeout time.Duration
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
		ClaimLease:      60 * time.Second,
		PublishTimeout:  30 * time.Second,
	}
}

// Validate validates the configuration
func (c *Config) Validate() error {
	if c.PollInterval <= 0 {
		return ErrInvalidConfig
	}
	if c.BatchSize <= 0 {
		return ErrInvalidConfig
	}
	if c.MaxRetries < 0 {
		return ErrInvalidConfig
	}
	if c.RetryDelay <= 0 {
		return ErrInvalidConfig
	}
	if c.Workers <= 0 {
		return ErrInvalidConfig
	}
	if c.ClaimLease <= 0 {
		return ErrInvalidConfig
	}
	if c.PublishTimeout <= 0 {
		return ErrInvalidConfig
	}
	if c.PublishTimeout >= c.ClaimLease {
		return ErrInvalidConfig
	}
	return nil
}
