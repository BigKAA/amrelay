// Status metrics (FR-O1): the gauges derived from the status collector's
// snapshot, rendered at scrape time. The collector reads the same published
// snapshots the status endpoints serve, so a scrape never waits on a worker
// goroutine (FR-O3).
//
// amrelay_build_info and amrelay_uptime_seconds describe the process;
// amrelay_alerts_active carries the same per-target firing and suppressed
// counts the target status reports, with 0 for a target this replica does
// not own (the numbers belong to the owner's snapshot, and an unowned
// replica must not alert on them).
package server

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/BigKAA/amrelay/internal/status"
)

// Metric names, exported for tests and dashboards.
const (
	// MetricAlertsActive is the active alert count of one target by status.
	MetricAlertsActive = "amrelay_alerts_active"
	// MetricUptimeSeconds is the seconds since the process started.
	MetricUptimeSeconds = "amrelay_uptime_seconds"
	// MetricBuildInfo is the constant 1 build description of the binary.
	MetricBuildInfo = "amrelay_build_info"
)

// statusCollector renders the snapshot gauges of the status collector at
// scrape time. Describe and Collect expose the same three descriptors, so a
// registry that receives the collector reports a stable family set even
// before Attach filled the snapshot with targets.
type statusCollector struct {
	snapshot  *status.Collector
	startedAt time.Time

	alerts *prometheus.Desc
	uptime *prometheus.Desc
	build  *prometheus.Desc
}

// newStatusCollector builds the collector for one status.Collector.
func newStatusCollector(c *status.Collector) prometheus.Collector {
	return &statusCollector{
		snapshot:  c,
		startedAt: c.StartedAt(),
		alerts: prometheus.NewDesc(MetricAlertsActive,
			"Active alerts of the target by status: firing and suppressed (alerts under a silence), as the last successful poll reported them; 0 for a target this replica does not own.",
			[]string{"target", "status"}, nil),
		uptime: prometheus.NewDesc(MetricUptimeSeconds,
			"Seconds since the amrelay process started.",
			nil, nil),
		build: prometheus.NewDesc(MetricBuildInfo,
			"Build information of the running amrelay binary; the value is always 1.",
			[]string{"version", "commit", "build_date", "goversion"}, nil),
	}
}

// Describe declares the three families with their label names; Collect
// renders the samples with the same descriptors.
func (c *statusCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.alerts
	ch <- c.uptime
	ch <- c.build
}

// Collect reads one snapshot and renders it. The alerts gauge is emitted for
// every configured target with both statuses, so a dashboard sees a target
// that never fired at 0 instead of missing it.
func (c *statusCollector) Collect(ch chan<- prometheus.Metric) {
	sn := c.snapshot.Snapshot()
	for _, t := range sn.Targets {
		firing, suppressed := 0.0, 0.0
		if t.Owned {
			firing = float64(t.Firing)
			suppressed = float64(t.Suppressed)
		}
		ch <- prometheus.MustNewConstMetric(c.alerts, prometheus.GaugeValue, firing, t.Name, "firing")
		ch <- prometheus.MustNewConstMetric(c.alerts, prometheus.GaugeValue, suppressed, t.Name, "suppressed")
	}
	ch <- prometheus.MustNewConstMetric(c.uptime, prometheus.GaugeValue, time.Since(c.startedAt).Seconds())
	ch <- prometheus.MustNewConstMetric(c.build, prometheus.GaugeValue, 1,
		sn.Build.Version, sn.Build.Commit, sn.Build.BuildDate, sn.Build.GoVersion)
}
