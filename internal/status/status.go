// Package status builds the merged runtime view that the telemetry server
// serves on its status endpoints (FR-O4, FR-O5): one target entry per
// configured target with the poll, delivery and reconciliation state, plus
// the runtime and build descriptions of the process.
//
// FR-O3: every source publishes its state through an atomic pointer or a
// mutex that is never held across I/O - the poller stores per-target
// snapshots, the dispatcher exposes lock-free counters with a brief queue
// snapshot under its mutex, the reconciler stores per-target snapshots, and
// the coordinator keeps its flags in atomics. Snapshot() only reads those
// published values and builds the merged view on demand, so the status
// endpoints (and the status gauges on /metrics) answer without waiting on
// any worker goroutine - even while a target's poll hangs inside an
// upstream request.
//
// The binding between the collector and the working components is late and
// race-free: the telemetry server is constructed and started before the
// poller, the dispatcher, the reconciler and the coordinator exist, so
// Collector.Attach receives them through an atomic pointer once they are
// built. Before that the snapshot reports zero targets and a Keep
// connection in state unknown, which is exactly what a scrape during
// startup must see.
package status

import (
	"fmt"
	"sync/atomic"
	"time"

	"github.com/BigKAA/amrelay/internal/coordination"
	"github.com/BigKAA/amrelay/internal/dispatcher"
	"github.com/BigKAA/amrelay/internal/poller"
	"github.com/BigKAA/amrelay/internal/reconcile"
)

// URL states, mirroring the poller's URLState values.
const (
	URLStateUp      = "up"
	URLStateDown    = "down"
	URLStateUnknown = "unknown"
)

// Keep connection states: unknown before any send attempt, error when the
// last delivery attempt of some target failed, ok otherwise.
const (
	KeepStateUnknown = "unknown"
	KeepStateOK      = "ok"
	KeepStateError   = "error"
)

// reconcileDisabledReason is the reason reported for a target when the
// process runs without a reconciler at all (keep.reconcile_enabled false).
const reconcileDisabledReason = "reconciliation is disabled"

// URL is the state of one configured URL in the last poll.
type URL struct {
	URL   string `json:"url"`
	State string `json:"state"` // up | down | unknown
	// Error explains why the last poll of this URL failed; omitted when it
	// succeeded.
	Error string `json:"error,omitempty"`
}

// Reconcile is the reconciliation snapshot of one target. The object is
// null-free: a target whose reconciliation never ran reports enabled false
// with the reason.
type Reconcile struct {
	Enabled        bool    `json:"enabled"`
	DisabledReason string  `json:"disabledReason,omitempty"`
	LastAttempt    *string `json:"lastAttempt"` // RFC3339 or null before the first attempt
	Result         string  `json:"result"`      // ok | skipped | error | "" before the first attempt
	Reason         string  `json:"reason,omitempty"`
	KeepAlerts     int     `json:"keepAlerts"`
	Matched        int     `json:"matched"`
	Resolved       int     `json:"resolved"`
}

// Target is the merged per-target view (FR-O5): the poll state, the delivery
// counters and the reconciliation result of one configured target. Times are
// RFC3339 strings or null before the first event, durations are seconds as
// floats, in the Prometheus targets style.
type Target struct {
	Name                string    `json:"name"`
	Owned               bool      `json:"owned"`
	URLs                []URL     `json:"urls"`
	Up                  bool      `json:"up"`
	LastPoll            *string   `json:"lastPoll"`
	LastPollDuration    float64   `json:"lastPollDuration"`
	LastError           string    `json:"lastError,omitempty"`
	ConsecutiveFailures int       `json:"consecutiveFailures"`
	Firing              int       `json:"firing"`
	Suppressed          int       `json:"suppressed"`
	Sent                int64     `json:"sent"`
	Failed              int64     `json:"failed"`
	Dropped             int64     `json:"dropped"`
	QueueDepth          int64     `json:"queueDepth"`
	LastSend            *string   `json:"lastSend"`
	LastSendError       string    `json:"lastSendError,omitempty"`
	Reconcile           Reconcile `json:"reconcile"`
}

// Coordination is the coordination description of this replica.
type Coordination struct {
	Type      string `json:"type"`
	Identity  string `json:"identity,omitempty"`
	Namespace string `json:"namespace,omitempty"`
	Ready     bool   `json:"ready"`
}

// Keep is the state of the connection to the centralized Keep, aggregated
// across the targets of this replica.
type Keep struct {
	URL       string `json:"url"`
	State     string `json:"state"` // unknown | ok | error
	LastError string `json:"lastError,omitempty"`
}

// Runtime is the runtime description served by /api/v1/status/runtimeinfo.
type Runtime struct {
	StartTime    string       `json:"startTime"`
	Mode         string       `json:"mode"`
	Coordination Coordination `json:"coordination"`
	Keep         Keep         `json:"keep"`
}

// Build is the build description served by /api/v1/status/buildinfo.
type Build struct {
	Version   string `json:"version"`
	Commit    string `json:"commit"`
	BuildDate string `json:"buildDate"`
	GoVersion string `json:"goVersion"`
}

// Snapshot is one merged view built on demand at scrape time.
type Snapshot struct {
	Targets     []Target  `json:"targets"`
	Runtime     Runtime   `json:"runtime"`
	Build       Build     `json:"build"`
	CollectedAt time.Time `json:"collectedAt"`
}

// PollerSource is the part of *poller.Poller the collector reads.
type PollerSource interface {
	Statuses() []poller.Status
}

// DispatcherSource is the part of *dispatcher.Dispatcher the collector reads.
type DispatcherSource interface {
	Statuses() []dispatcher.Status
}

// ReconcileSource is the part of *reconcile.Reconciler the collector reads.
// The wiring passes nil when reconciliation is off: every target then
// reports reconcile.enabled false with the disabled reason.
type ReconcileSource interface {
	Statuses() []reconcile.Status
}

// Sources binds the working components to the collector. Targets carries the
// configured target names in configuration order; the snapshot keeps that
// order no matter how the sources sort themselves internally. Coordination
// returns the coordinator's static description and its readiness.
type Sources struct {
	Targets      []string
	Poller       PollerSource
	Dispatcher   DispatcherSource
	Reconciler   ReconcileSource
	KeepURL      string
	Mode         string
	Coordination func() (coordination.Info, bool)
}

// Collector builds merged status snapshots on demand. Build one at startup
// (New), hand it to the telemetry server, and bind the working components
// with Attach once they exist.
type Collector struct {
	startedAt time.Time
	build     Build

	// sources is stored through an atomic pointer because Attach happens
	// after the telemetry server already serves scrapes (FR-O3).
	sources atomic.Pointer[Sources]
}

// New builds the collector with the process start time and the build
// fields. Until Attach the snapshots report zero targets, an empty runtime
// description and a Keep connection in state unknown.
func New(startedAt time.Time, build Build) *Collector {
	return &Collector{startedAt: startedAt, build: build}
}

// StartedAt returns the process start time the collector was built with;
// the uptime gauge of the telemetry server derives from it.
func (c *Collector) StartedAt() time.Time { return c.startedAt }

// Attach binds the working components. It must be called exactly once, when
// the poller, the dispatcher, the reconciler and the coordinator exist; a
// second call is a wiring bug and panics.
func (c *Collector) Attach(s Sources) {
	if !c.sources.CompareAndSwap(nil, &s) {
		panic("status: Attach called twice; the sources are bound once at startup")
	}
}

// Snapshot builds the merged view on demand from the published snapshots of
// the sources. It never blocks on a worker goroutine (see the package
// comment) and never fails: a source that reports nothing yields zero
// values.
func (c *Collector) Snapshot() Snapshot {
	sn := Snapshot{
		Targets: []Target{},
		Runtime: Runtime{
			StartTime: rfc3339(c.startedAt),
			Keep:      Keep{State: KeepStateUnknown},
		},
		Build:       c.build,
		CollectedAt: time.Now(),
	}

	src := c.sources.Load()
	if src == nil {
		return sn
	}
	sn.Runtime.Mode = src.Mode
	sn.Runtime.Keep.URL = src.KeepURL
	if src.Coordination != nil {
		info, ready := src.Coordination()
		sn.Runtime.Coordination = Coordination{
			Type:      info.Type,
			Identity:  info.Identity,
			Namespace: info.Namespace,
			Ready:     ready,
		}
	}

	pollerBy := index(src.Poller, func(s poller.Status) string { return s.Target })
	dispatcherBy := index(src.Dispatcher, func(s dispatcher.Status) string { return s.Target })
	reconcilerBy := index(src.Reconciler, func(s reconcile.Status) string { return s.Target })

	keepErrored := false
	keepSent := false
	var keepErrTarget, keepErrText string
	for _, name := range src.Targets {
		t := Target{
			Name:      name,
			URLs:      []URL{},
			LastPoll:  nil,
			LastSend:  nil,
			Reconcile: Reconcile{Enabled: false, DisabledReason: reconcileDisabledReason},
		}
		if ps, ok := pollerBy[name]; ok {
			t.Owned = ps.Owned
			t.Up = ps.Up
			t.LastPoll = rfc3339Ptr(ps.LastPoll)
			t.LastPollDuration = ps.LastDuration.Seconds()
			t.LastError = ps.LastError
			t.ConsecutiveFailures = ps.ConsecutiveFailures
			t.Firing = ps.Firing
			t.Suppressed = ps.Suppressed
			for _, u := range ps.URLs {
				t.URLs = append(t.URLs, URL{URL: u.URL, State: string(u.State), Error: u.Error})
			}
		}
		if ds, ok := dispatcherBy[name]; ok {
			t.Sent = ds.Sent
			t.Failed = ds.Failed
			t.Dropped = ds.Dropped
			t.QueueDepth = ds.QueueDepth
			t.LastSend = rfc3339Ptr(ds.LastSend)
			t.LastSendError = ds.LastError
			switch {
			case ds.LastError != "":
				// The worst state wins across targets; the first target in
				// configuration order with a failed last attempt carries the
				// error text.
				keepErrored = true
				if keepErrTarget == "" {
					keepErrTarget, keepErrText = name, ds.LastError
				}
			case !ds.LastSend.IsZero():
				keepSent = true
			}
		}
		if rs, ok := reconcilerBy[name]; ok {
			t.Reconcile = Reconcile{
				Enabled:        rs.Enabled,
				DisabledReason: rs.DisabledReason,
				LastAttempt:    rfc3339Ptr(rs.LastAttempt),
				Result:         rs.Result,
				Reason:         rs.Reason,
				KeepAlerts:     rs.KeepAlerts,
				Matched:        rs.Matched,
				Resolved:       rs.Resolved,
			}
		}
		sn.Targets = append(sn.Targets, t)
	}

	switch {
	case keepErrored:
		sn.Runtime.Keep.State = KeepStateError
		sn.Runtime.Keep.LastError = fmt.Sprintf("target %q: %s", keepErrTarget, keepErrText)
	case keepSent:
		sn.Runtime.Keep.State = KeepStateOK
	}
	return sn
}

// index collects the statuses of one source by target name; a nil source
// yields nothing.
func index[S any](src interface{ Statuses() []S }, key func(S) string) map[string]S {
	if src == nil {
		return nil
	}
	out := make(map[string]S)
	for _, s := range src.Statuses() {
		out[key(s)] = s
	}
	return out
}

// rfc3339 renders a time for the runtime description; the start time is
// always known, so there is no null form here.
func rfc3339(t time.Time) string { return t.Format(time.RFC3339) }

// rfc3339Ptr renders an optional time: a zero time becomes null, as the
// Prometheus targets style expects for a field with no event yet.
func rfc3339Ptr(t time.Time) *string {
	if t.IsZero() {
		return nil
	}
	s := rfc3339(t)
	return &s
}
