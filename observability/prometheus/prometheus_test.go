package prometheus

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestObserver_RecordsMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	obs := NewObserver(reg)

	obs.MessageEnqueued()
	obs.MessageEnqueued()
	obs.ClaimBatchObserved(5, 10*time.Millisecond)
	obs.PublishObserved(true, 20*time.Millisecond)
	obs.PublishObserved(false, 5*time.Millisecond)
	obs.MessageRetried()
	obs.MessageDeadLettered()
	obs.ClaimLost()
	obs.InFlightChanged(1)
	obs.BacklogObserved(7, 3*time.Second)

	if got := testutil.ToFloat64(obs.enqueued); got != 2 {
		t.Errorf("enqueued = %v, want 2", got)
	}
	if got := testutil.ToFloat64(obs.claimed); got != 5 {
		t.Errorf("claimed = %v, want 5", got)
	}
	if got := testutil.ToFloat64(obs.publish.WithLabelValues("success")); got != 1 {
		t.Errorf("publish success = %v, want 1", got)
	}
	if got := testutil.ToFloat64(obs.publish.WithLabelValues("failure")); got != 1 {
		t.Errorf("publish failure = %v, want 1", got)
	}
	if got := testutil.ToFloat64(obs.retried); got != 1 {
		t.Errorf("retried = %v, want 1", got)
	}
	if got := testutil.ToFloat64(obs.dead); got != 1 {
		t.Errorf("dead = %v, want 1", got)
	}
	if got := testutil.ToFloat64(obs.claimLost); got != 1 {
		t.Errorf("claimLost = %v, want 1", got)
	}
	if got := testutil.ToFloat64(obs.inFlight); got != 1 {
		t.Errorf("inFlight = %v, want 1", got)
	}
	if got := testutil.ToFloat64(obs.pending); got != 7 {
		t.Errorf("pending = %v, want 7", got)
	}
	if got := testutil.ToFloat64(obs.oldest); got != 3 {
		t.Errorf("oldest = %v, want 3", got)
	}
}

func TestObserver_NoHighCardinalityLabels(t *testing.T) {
	reg := prometheus.NewRegistry()
	NewObserver(reg)

	// Every metric must have zero or one bounded label (publish result).
	// Message IDs / error strings would show up as extra label names here.
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, mf := range mfs {
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() != "result" && l.GetName() != "le" {
					t.Errorf("metric %s has unexpected label %q (cardinality risk)", mf.GetName(), l.GetName())
				}
			}
		}
	}
}
