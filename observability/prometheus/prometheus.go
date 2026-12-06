// Package prometheus adapts the outbox.Observer interface to Prometheus
// metrics. It is optional: the core library has no Prometheus dependency —
// import this package only if you want Prometheus instrumentation.
//
// All metrics use a fixed, low-cardinality label set (no message IDs,
// aggregate IDs, or error strings). Register the observer with
// processor.SetObserver / outbox.OutboxService.SetObserver and expose the
// registry with promhttp.Handler().
package prometheus

import (
	"time"

	"github.com/navidmafakheri/outbox-go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Observer implements outbox.Observer by recording Prometheus metrics.
// Create it with NewObserver, passing the registry to expose.
type Observer struct {
	enqueued     prometheus.Counter
	claimed      prometheus.Counter
	claimLatency prometheus.Histogram
	publish      *prometheus.CounterVec
	publishLat   prometheus.Histogram
	retried      prometheus.Counter
	dead         prometheus.Counter
	claimLost    prometheus.Counter
	inFlight     prometheus.Gauge
	pending      prometheus.Gauge
	oldest       prometheus.Gauge
}

// NewObserver registers the outbox metrics on the given registerer (use
// prometheus.DefaultRegisterer for the default registry) and returns an
// Observer ready to pass to processor.SetObserver.
func NewObserver(reg prometheus.Registerer) *Observer {
	factory := promauto.With(reg)
	return &Observer{
		enqueued: factory.NewCounter(prometheus.CounterOpts{
			Namespace: "outbox", Name: "enqueued_total",
			Help: "Messages saved to the outbox.",
		}),
		claimed: factory.NewCounter(prometheus.CounterOpts{
			Namespace: "outbox", Name: "claimed_total",
			Help: "Messages claimed for dispatch.",
		}),
		claimLatency: factory.NewHistogram(prometheus.HistogramOpts{
			Namespace: "outbox", Name: "claim_duration_seconds",
			Help:    "Latency of claim-batch operations.",
			Buckets: prometheus.DefBuckets,
		}),
		publish: factory.NewCounterVec(prometheus.CounterOpts{
			Namespace: "outbox", Name: "publish_total",
			Help: "Publish attempts by outcome.",
		}, []string{"result"}), // result: success | failure — bounded cardinality
		publishLat: factory.NewHistogram(prometheus.HistogramOpts{
			Namespace: "outbox", Name: "publish_duration_seconds",
			Help:    "Latency of broker publish (confirmed).",
			Buckets: prometheus.DefBuckets,
		}),
		retried: factory.NewCounter(prometheus.CounterOpts{
			Namespace: "outbox", Name: "retried_total",
			Help: "Failed messages scheduled for retry.",
		}),
		dead: factory.NewCounter(prometheus.CounterOpts{
			Namespace: "outbox", Name: "dead_total",
			Help: "Messages that exhausted retries (dead-lettered).",
		}),
		claimLost: factory.NewCounter(prometheus.CounterOpts{
			Namespace: "outbox", Name: "claim_lost_total",
			Help: "Complete/fail updates that lost the claim (reclaimed elsewhere).",
		}),
		inFlight: factory.NewGauge(prometheus.GaugeOpts{
			Namespace: "outbox", Name: "in_flight",
			Help: "Messages currently being published.",
		}),
		pending: factory.NewGauge(prometheus.GaugeOpts{
			Namespace: "outbox", Name: "pending",
			Help: "Claimable messages in the outbox.",
		}),
		oldest: factory.NewGauge(prometheus.GaugeOpts{
			Namespace: "outbox", Name: "oldest_pending_seconds",
			Help: "Age of the oldest claimable message.",
		}),
	}
}

var _ outbox.Observer = (*Observer)(nil)

func (o *Observer) MessageEnqueued() { o.enqueued.Inc() }

func (o *Observer) ClaimBatchObserved(claimed int, took time.Duration) {
	o.claimed.Add(float64(claimed))
	o.claimLatency.Observe(took.Seconds())
}

func (o *Observer) PublishObserved(success bool, took time.Duration) {
	result := "success"
	if !success {
		result = "failure"
	}
	o.publish.WithLabelValues(result).Inc()
	if success {
		o.publishLat.Observe(took.Seconds())
	}
}

func (o *Observer) MessageRetried()      { o.retried.Inc() }
func (o *Observer) MessageDeadLettered() { o.dead.Inc() }
func (o *Observer) ClaimLost()           { o.claimLost.Inc() }

func (o *Observer) InFlightChanged(delta int) { o.inFlight.Add(float64(delta)) }

func (o *Observer) BacklogObserved(pending int, oldest time.Duration) {
	o.pending.Set(float64(pending))
	o.oldest.Set(oldest.Seconds())
}
