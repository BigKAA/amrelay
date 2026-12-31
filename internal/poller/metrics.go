// Poller metrics (FR-O1, this phase): polls, poll duration and availability
// per target. The collectors are registered on the registry given through
// Options; a nil registry disables metrics.
//
// Two pollers built with the same registry fail with a registration error:
// silently reusing collectors across pollers would merge the state of two
// configurations into one metric series, so the duplicate registration is
// reported instead (the simpler correct behavior). When a registration fails
// midway, the collectors registered by this call are removed again, so the
// registry stays clean.
package poller

import (
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Metric names, exported for tests and dashboards.
const (
	// MetricPollTotal counts polls of one target by outcome: success (every
	// URL answered), partial (an HA cluster answered with failures) or
	// error (no URL answered).
	MetricPollTotal = "amrelay_poll_total"
	// MetricPollDurationSeconds observes the wall time of one poll (all
	// URLs of the target).
	MetricPollDurationSeconds = "amrelay_poll_duration_seconds"
	// MetricUp is 1 when at least one URL of the target answered in the
	// last poll, otherwise 0; 0 before the first poll and while the target
	// is not owned by this replica.
	MetricUp = "amrelay_up"
)

// Poll outcomes, the values of the result label of MetricPollTotal.
const (
	ResultSuccess = "success"
	ResultPartial = "partial"
	ResultError   = "error"
)

const (
	labelTarget = "target"
	labelResult = "result"
)

// pollMetrics holds the collectors of one poller. Every method tolerates a
// nil receiver: without a registry nothing is recorded.
type pollMetrics struct {
	pollTotal   *prometheus.CounterVec
	pollSeconds *prometheus.HistogramVec
	up          *prometheus.GaugeVec
}

// newPollMetrics builds and registers the collectors. The up series of every
// target is created at 0, so amrelay_up exists before the first poll.
func newPollMetrics(reg prometheus.Registerer, targets []string) (*pollMetrics, error) {
	if reg == nil {
		return nil, nil
	}
	m := &pollMetrics{
		pollTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricPollTotal,
			Help: "Polls of one target by outcome: success when every URL answered, partial when an HA cluster answered with failures, error when no URL answered.",
		}, []string{labelTarget, labelResult}),
		pollSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    MetricPollDurationSeconds,
			Help:    "Wall time of one poll of a target (all URLs).",
			Buckets: prometheus.DefBuckets,
		}, []string{labelTarget}),
		up: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: MetricUp,
			Help: "1 when at least one URL of the target answered in the last poll, otherwise 0 (0 before the first poll).",
		}, []string{labelTarget}),
	}
	registered := make([]prometheus.Collector, 0, 3)
	for _, c := range []prometheus.Collector{m.pollTotal, m.pollSeconds, m.up} {
		if err := reg.Register(c); err != nil {
			for _, done := range registered {
				reg.Unregister(done)
			}
			return nil, fmt.Errorf("poller: cannot register metrics: %w", err)
		}
		registered = append(registered, c)
	}
	for _, name := range targets {
		m.up.WithLabelValues(name) // the series exists at 0 before the first poll
	}
	return m, nil
}

// record counts one poll and observes its wall time.
func (m *pollMetrics) record(target, result string, duration time.Duration) {
	if m == nil {
		return
	}
	m.pollTotal.WithLabelValues(target, result).Inc()
	m.pollSeconds.WithLabelValues(target).Observe(duration.Seconds())
}

// setUp publishes the availability of the target after a poll.
func (m *pollMetrics) setUp(target string, up bool) {
	if m == nil {
		return
	}
	value := 0.0
	if up {
		value = 1
	}
	m.up.WithLabelValues(target).Set(value)
}
