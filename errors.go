package outbox

import "errors"

var (
	// ErrMessageNotFound is returned when a message is not found
	ErrMessageNotFound = errors.New("message not found")

	// ErrInvalidMessage is returned when a message is invalid
	ErrInvalidMessage = errors.New("invalid message")

	// ErrStoreUnavailable is returned when the store is unavailable
	ErrStoreUnavailable = errors.New("store unavailable")

	// ErrPublisherUnavailable is returned when the publisher is unavailable
	ErrPublisherUnavailable = errors.New("publisher unavailable")

	// ErrTransactionRequired is returned when a transaction is required
	ErrTransactionRequired = errors.New("transaction required")
)
