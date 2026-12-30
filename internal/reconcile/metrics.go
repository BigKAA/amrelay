// Reconciler metrics (FR-O1): reconciliation attempts per target by result.
// The collector is registered on the registry given through Options; a nil
// registry disables metrics. All three result series of a reconciled target
// are pre-created at 0, so a target that never skips or fails still exposes
// its skipped and error series to dashboards and alerting rules.
//
// Two reconcilers built with the same registry fail with a registration
// error: silently reusing collectors across reconcilers would merge the
// state of two configurations into one metric series, so the duplicate
// registration is reported instead (the same behavior as the poller and the
// dispatcher).
package reconcile

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
)

// MetricReconcileTotal counts reconciliation attempts per target by result.
// Exported for tests and dashboards.
const MetricReconcileTotal = "amrelay_reconcile_total"

const (
	labelTarget = "target"
	labelResult = "result"
)

// reconcileMetrics holds the collector of one reconciler. The method
// tolerates a nil receiver: without a registry nothing is recorded.
type reconcileMetrics struct {
	total *prometheus.CounterVec
}

// newReconcileMetrics builds and registers the collector and pre-creates the
// three result series of every reconciled target.
func newReconcileMetrics(reg prometheus.Registerer, targets []string) (*reconcileMetrics, error) {
	if reg == nil {
		return nil, nil
	}
	m := &reconcileMetrics{
		total: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricReconcileTotal,
			Help: "Reconciliation attempts per target by result: ok (orphaned alerts resolved or nothing to resolve), skipped (no keep alert matched the tracked fingerprints, FR-R2), error (the keep query failed).",
		}, []string{labelTarget, labelResult}),
	}
	if err := reg.Register(m.total); err != nil {
		return nil, fmt.Errorf("reconcile: cannot register metrics: %w", err)
	}
	for _, name := range targets {
		for _, result := range []string{ResultOK, ResultSkipped, ResultError} {
			m.total.WithLabelValues(name, result) // the series exists at 0 before the first attempt
		}
	}
	return m, nil
}

// add counts one finished attempt under its result.
func (m *reconcileMetrics) add(target, result string) {
	if m == nil {
		return
	}
	m.total.WithLabelValues(target, result).Inc()
}
