// Dispatcher metrics (FR-O1, this phase): sent, failed and dropped events
// and the queue depth per target. The collectors are registered on the
// registry given through Options; a nil registry disables metrics.
//
// Two dispatchers built with the same registry fail with a registration
// error: silently reusing collectors across dispatchers would merge the
// state of two configurations into one metric series, so the duplicate
// registration is reported instead (the same behavior as the poller). When a
// registration fails midway, the collectors registered by this call are
// removed again, so the registry stays clean.
package dispatcher

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
)

// Metric names, exported for tests and dashboards.
const (
	// MetricEventsSentTotal counts the events delivered to Keep per target.
	MetricEventsSentTotal = "amrelay_events_sent_total"
	// MetricEventsFailedTotal counts the events lost permanently per target,
	// by reason: rejected (a permanent Keep answer) or shutdown (left in the
	// queue when the shutdown budget ended).
	MetricEventsFailedTotal = "amrelay_events_failed_total"
	// MetricEventsDroppedTotal counts the events dropped on queue overflow
	// per target: the incoming batch did not fit and was dropped whole.
	MetricEventsDroppedTotal = "amrelay_events_dropped_total"
	// MetricQueueDepth is the number of events currently queued per target.
	MetricQueueDepth = "amrelay_queue_depth"
)

// Reason label values of MetricEventsFailedTotal.
const (
	// ReasonRejected marks the events of a batch Keep answered with a
	// permanent status (or a payload that could not be rendered).
	ReasonRejected = "rejected"
	// ReasonShutdown marks the events still queued when the shutdown budget
	// ended.
	ReasonShutdown = "shutdown"
)

const (
	labelTarget = "target"
	labelReason = "reason"
)

// dispatchMetrics holds the collectors of one dispatcher. Every method
// tolerates a nil receiver: without a registry nothing is recorded.
type dispatchMetrics struct {
	sent    *prometheus.CounterVec
	failed  *prometheus.CounterVec
	dropped *prometheus.CounterVec
	depth   *prometheus.GaugeVec
}

// newDispatchMetrics builds and registers the collectors. The depth series
// of every target is created at 0, so amrelay_queue_depth exists before the
// first batch.
func newDispatchMetrics(reg prometheus.Registerer, targets []string) (*dispatchMetrics, error) {
	if reg == nil {
		return nil, nil
	}
	m := &dispatchMetrics{
		sent: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricEventsSentTotal,
			Help: "Events delivered to Keep per target.",
		}, []string{labelTarget}),
		failed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricEventsFailedTotal,
			Help: "Events lost permanently per target: rejected by a permanent Keep answer, or left queued when the shutdown budget ended.",
		}, []string{labelTarget, labelReason}),
		dropped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricEventsDroppedTotal,
			Help: "Events dropped on queue overflow per target: the incoming batch did not fit the queue and was dropped whole.",
		}, []string{labelTarget}),
		depth: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: MetricQueueDepth,
			Help: "Events currently queued per target.",
		}, []string{labelTarget}),
	}
	registered := make([]prometheus.Collector, 0, 4)
	for _, c := range []prometheus.Collector{m.sent, m.failed, m.dropped, m.depth} {
		if err := reg.Register(c); err != nil {
			for _, done := range registered {
				reg.Unregister(done)
			}
			return nil, fmt.Errorf("dispatcher: cannot register metrics: %w", err)
		}
		registered = append(registered, c)
	}
	for _, name := range targets {
		m.depth.WithLabelValues(name) // the series exists at 0 before the first batch
	}
	return m, nil
}

// addSent counts n delivered events.
func (m *dispatchMetrics) addSent(target string, n int) {
	if m == nil {
		return
	}
	m.sent.WithLabelValues(target).Add(float64(n))
}

// addFailed counts n permanently lost events under the given reason.
func (m *dispatchMetrics) addFailed(target, reason string, n int) {
	if m == nil {
		return
	}
	m.failed.WithLabelValues(target, reason).Add(float64(n))
}

// addDropped counts n events dropped on queue overflow.
func (m *dispatchMetrics) addDropped(target string, n int) {
	if m == nil {
		return
	}
	m.dropped.WithLabelValues(target).Add(float64(n))
}

// setQueueDepth publishes the current queue depth.
func (m *dispatchMetrics) setQueueDepth(target string, depth int) {
	if m == nil {
		return
	}
	m.depth.WithLabelValues(target).Set(float64(depth))
}
