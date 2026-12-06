package processor

import (
	"testing"
	"time"
)

func TestBackoff_BoundedByCap(t *testing.T) {
	base := time.Second
	const maxBackoff = 15 * time.Minute

	for retry := 1; retry < 30; retry++ {
		d := backoff(base, retry)
		if d < 0 {
			t.Errorf("retry %d: negative delay %v", retry, d)
		}
		if d > maxBackoff {
			t.Errorf("retry %d: delay %v exceeds cap %v", retry, d, maxBackoff)
		}
	}
}

func TestBackoff_FirstRetryWithinBase(t *testing.T) {
	base := 5 * time.Second
	// First retry must be jittered within [0, base] (never more than base).
	for i := 0; i < 100; i++ {
		d := backoff(base, 1)
		if d < 0 || d > base {
			t.Fatalf("first retry delay %v out of [0, %v]", d, base)
		}
	}
}

func TestBackoff_HasJitter(t *testing.T) {
	base := time.Second
	// With jitter, repeated calls for the same retry count should not all
	// return the identical value (full-jitter decorrelates retries).
	seen := make(map[time.Duration]struct{})
	for i := 0; i < 50; i++ {
		seen[backoff(base, 4)] = struct{}{}
	}
	if len(seen) < 2 {
		t.Errorf("expected jittered (varying) delays, got %d distinct values", len(seen))
	}
}

func TestBackoff_GrowsWithRetries(t *testing.T) {
	base := time.Second
	// The jittered ceiling must grow: the max possible delay at retry N+1 is
	// at least the max at retry N (until the cap).
	var prevCeiling time.Duration
	for retry := 1; retry <= 6; retry++ {
		var max time.Duration
		for i := 0; i < 200; i++ {
			if d := backoff(base, retry); d > max {
				max = d
			}
		}
		if max < prevCeiling/2 { // allow jitter variance but expect growth trend
			t.Errorf("retry %d ceiling %v shrank vs previous %v", retry, max, prevCeiling)
		}
		prevCeiling = max
	}
}
