// Silence operation metrics (FR-S7): one counter of the create and delete
// operations per target by result. The collector is registered on the
// registry given through Options; a nil registry disables metrics. All four
// series of a target (create/delete x success/error) are pre-created at 0,
// so a target that never failed still exposes its error series to
// dashboards and alerting rules.
//
// Two handlers built with the same registry fail with a registration error:
// silently reusing collectors across handlers would merge the state of two
// configurations into one metric series, so the duplicate registration is
// reported instead (the same behavior as the poller and the dispatcher).
package silences

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
)

// MetricOperationsTotal counts the silence create and delete operations per
// target by operation and result. Exported for tests and dashboards.
const MetricOperationsTotal = "amrelay_silence_operations_total"

// Operation and result label values.
const (
	opCreate = "create"
	opDelete = "delete"

	resultSuccess = "success"
	resultError   = "error"
)

const labelTarget = "target"

// opMetrics holds the collector of one handler. The method tolerates a nil
// receiver: without a registry nothing is recorded.
type opMetrics struct {
	total *prometheus.CounterVec
}

// newOpMetrics builds and registers the collector and pre-creates the four
// series of every target.
func newOpMetrics(reg prometheus.Registerer, targets []string) (*opMetrics, error) {
	if reg == nil {
		return nil, nil
	}
	m := &opMetrics{
		total: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricOperationsTotal,
			Help: "Silence write operations per target by operation (create, delete) and result (success, error).",
		}, []string{labelTarget, "operation", "result"}),
	}
	if err := reg.Register(m.total); err != nil {
		return nil, fmt.Errorf("silences: cannot register metrics: %w", err)
	}
	for _, name := range targets {
		for _, operation := range []string{opCreate, opDelete} {
			for _, result := range []string{resultSuccess, resultError} {
				m.total.WithLabelValues(name, operation, result) // the series exists at 0 before the first operation
			}
		}
	}
	return m, nil
}

// record counts one finished operation under its result.
func (m *opMetrics) record(target, operation, result string) {
	if m == nil {
		return
	}
	m.total.WithLabelValues(target, operation, result).Inc()
}
