// Facade metrics: one counter of the forwarded requests per target, method,
// route and answered status code. The collector is registered on the
// registry given through Options; a nil registry disables metrics. The
// series are created on first use - the label space (target x method x
// route x code) is wide and mostly empty, so pre-creating it would only
// inflate every scrape.
//
// Requests under /am/ that no route claimed are access-logged but not
// counted: they carry no route. Unknown target names are recorded under the
// "unknown" label when they do not match the target name pattern, and method
// values outside GET, POST and DELETE collapse into "other", so a hostile
// caller cannot grow the label cardinality.
//
// Two handlers built with the same registry fail with a registration error:
// silently reusing collectors across handlers would merge the state of two
// configurations into one metric series (the same behavior as the poller
// and the dispatcher).
package facade

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
)

// MetricRequestsTotal counts the forwarded facade requests per target,
// method, route and answered status code. Exported for tests and dashboards.
const MetricRequestsTotal = "amrelay_facade_requests_total"

// facadeMetrics holds the collector of one handler. The method tolerates a
// nil receiver: without a registry nothing is recorded.
type facadeMetrics struct {
	total *prometheus.CounterVec
}

// newFacadeMetrics builds and registers the collector.
func newFacadeMetrics(reg prometheus.Registerer) (*facadeMetrics, error) {
	if reg == nil {
		return nil, nil
	}
	m := &facadeMetrics{
		total: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricRequestsTotal,
			Help: "Facade requests per target, method, route (alerts, silences, silence, status) and answered status code.",
		}, []string{"target", "method", "route", "code"}),
	}
	if err := reg.Register(m.total); err != nil {
		return nil, fmt.Errorf("facade: cannot register metrics: %w", err)
	}
	return m, nil
}

// record counts one answered facade request.
func (m *facadeMetrics) record(target, method, route, code string) {
	if m == nil {
		return
	}
	m.total.WithLabelValues(target, method, route, code).Inc()
}
