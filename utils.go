package outbox

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"time"
)

// generateID generates a unique, sortable ID for a message.
// Format: 8-byte timestamp (UnixNano) + 8-byte random = 16 bytes hex-encoded.
// This ensures IDs are roughly sortable by creation time while maintaining uniqueness.
func generateID() string {
	var b [16]byte

	// First 8 bytes: timestamp (big-endian for sortable property)
	binary.BigEndian.PutUint64(b[:8], uint64(time.Now().UnixNano()))

	// Last 8 bytes: cryptographically secure random
	if _, err := rand.Read(b[8:]); err != nil {
		// Fallback to timestamp-only if random fails (very rare)
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}

	return hex.EncodeToString(b[:])
}
