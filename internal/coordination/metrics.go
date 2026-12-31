// The coordination metric: the per-target ownership gauge. The series of
// every configured target is pre-created at construction, so an alerting
// rule never waits for the first ownership change to see a target.
//
// Two coordinators built with the same registry fail with a registration
// error, mirroring the poller: silently reusing collectors would merge the
// state of two configurations into one series.
//
// Alerting on a multi-replica deployment (the owner sees the target down;
// no replica owns the target at all):
//
//	amrelay_lease_active{target} == 1 and amrelay_up{target} == 0
//	sum by (target) (amrelay_lease_active) == 0
package coordination

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
)

// MetricLeaseActive is 1 while this replica owns the target, 0 otherwise.
// Exported for tests and dashboards.
const MetricLeaseActive = "amrelay_lease_active"

const labelTarget = "target"

// leaseMetrics holds the ownership gauge of one coordinator. Every method
// tolerates a nil receiver: without a registry nothing is recorded.
type leaseMetrics struct {
	active *prometheus.GaugeVec
}

// newLeaseMetrics builds and registers the gauge with a pre-created series
// per target (all at 0; the constructor sets the owned ones to 1 right
// after).
func newLeaseMetrics(reg prometheus.Registerer, targets []string) (*leaseMetrics, error) {
	if reg == nil {
		return nil, nil
	}
	m := &leaseMetrics{
		active: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: MetricLeaseActive,
			Help: "1 while this replica owns the target, 0 otherwise. Alert when the owning replica reports the target down (lease_active == 1 and amrelay_up == 0) or when no replica owns the target (sum by (target) (amrelay_lease_active) == 0).",
		}, []string{labelTarget}),
	}
	if err := reg.Register(m.active); err != nil {
		return nil, fmt.Errorf("coordination: cannot register metrics: %w", err)
	}
	for _, name := range targets {
		m.active.WithLabelValues(name) // the series exists before Run
	}
	return m, nil
}

// set publishes the ownership of one target.
func (m *leaseMetrics) set(target string, owned bool) {
	if m == nil {
		return
	}
	value := 0.0
	if owned {
		value = 1
	}
	m.active.WithLabelValues(target).Set(value)
}
