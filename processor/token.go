package processor

import (
	"crypto/rand"
	"encoding/hex"
)

// newToken returns a unique claim token for a batch.
func newToken() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err) // crypto/rand failure is unrecoverable
	}
	return hex.EncodeToString(b[:])
}
