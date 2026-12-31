// Package poller runs the polling loop of amrelay: one goroutine per target
// fetches the alerts of its Alertmanager HA cluster with the alertmanager
// client, feeds successful polls into the per-target state tracker, and
// publishes Prometheus metrics and a status snapshot for telemetry.
//
// Loop: Run starts one goroutine per target. Each goroutine polls
// immediately, then on every tick of the target poll interval; a slow or
// hanging target never delays another target because the goroutines share no
// locks on the hot path. In-flight requests are bound to the run context, so
// cancelling it stops every goroutine promptly (the serve shutdown relies on
// this).
//
// Labels: the configured labels of a target (the global labels overlaid with
// the target labels) are merged into the poll result BEFORE the state
// machine, so the tracker compares content on the final label set and every
// event carries the final labels, the relayed fingerprint and the source
// labels as Alertmanager sent them. A target without configured labels skips
// the merger entirely. Under the override policy two Alertmanager alerts can
// collapse into one final label set and one relayed fingerprint; the tracker
// keeps them apart by the source fingerprint and, when one of them
// disappears, re-sends the survivor instead of emitting a resolved event for
// the shared fingerprint (see the state package).
//
// Reconciliation: when Options.Reconcile is set, every successful poll hands
// the target to the step afterwards, inline in the same goroutine (FR-R1);
// see the Options comment for the ordering contract.
//
// FR-T3 guarantee: when every URL of a target is unreachable, the client
// reports ErrAllDown and the poller does not touch the tracker and emits no
// events. The alert state freezes until at least one URL answers again, so a
// full outage never produces false resolved alerts. A poll where at least
// one URL answered is a successful poll even on an HA cluster with failing
// members: its per-URL failures are visible in the snapshot and the
// amrelay_poll_total{result="partial"} series.
//
// Concurrency: one goroutine owns one tracker (a tracker is not safe for
// concurrent use) and copies Counts() and Present() into the snapshots it
// owns. The only state shared with other goroutines is the per-target
// status and alert snapshots published through atomic pointers and the
// Prometheus metrics, all safe for lock-free reads (FR-O3): telemetry and
// the silence API read Statuses, Alerts and Client without waiting on any
// worker lock.
package poller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/config"
	"github.com/BigKAA/amrelay/internal/labels"
	"github.com/BigKAA/amrelay/internal/state"
)

// Options configures the poller.
type Options struct {
	// Config is the validated configuration; Mode, ResolveAfter,
	// RefreshInterval and Targets are used.
	Config *config.Config
	// Registry receives the poller metrics; nil disables metrics.
	Registry prometheus.Registerer
	// Logger receives lifecycle and failure logs; nil uses slog.Default().
	Logger *slog.Logger
	// UserAgent is forwarded to the Alertmanager client; optional.
	UserAgent string
	// Events is called from the target goroutine after each poll that
	// produced events; it must return quickly. Optional.
	Events func(target string, batch []state.Event)
	// Reconcile runs the Keep reconciliation step of one target (FR-R1).
	// It is called INLINE in the target goroutine, only on the successful
	// branch of a poll, only while the run context is alive, after the
	// events of that poll were handed to Events and after the snapshot was
	// stored: it sees exactly the tracker state that produced the poll
	// events, and its own event batches enter the same Events callback
	// after them, in the same per-target order. Because the step is inline,
	// a slow Keep query delays the next poll of that target (other targets
	// are unaffected; they share no locks on the hot path). tracked returns
	// a fresh copy of the relayed fingerprints the tracker currently holds;
	// emit hands one event batch to the same callback Events uses. Nil
	// disables reconciliation.
	Reconcile func(ctx context.Context, target string, tracked func() map[string]struct{}, emit func([]state.Event))
	// Now is the clock used for poll times; nil means time.Now. For tests.
	Now func() time.Time
}

// Poller runs one polling loop per configured target.
type Poller struct {
	logger    *slog.Logger
	events    func(target string, batch []state.Event)
	reconcile func(ctx context.Context, target string, tracked func() map[string]struct{}, emit func([]state.Event))
	now       func() time.Time
	metrics   *pollMetrics
	targets   []*targetWorker
}

// targetWorker is the per-target state: the client, label merger and tracker
// it owns, the published snapshots, and the loop bookkeeping owned by its
// goroutine.
type targetWorker struct {
	name     string
	client   *alertmanager.Client
	merger   *labels.Merger
	tracker  *state.Tracker
	interval time.Duration
	refresh  time.Duration

	snapshot atomic.Pointer[Status]
	// alerts is the published alert snapshot: the present alerts after the
	// last successful poll, with final labels and source fields. It is
	// replaced wholesale, never mutated, and empty before the first success.
	alerts atomic.Pointer[[]alertmanager.Alert]

	// Everything below is owned by the target goroutine only.
	failures    int       // consecutive polls with every URL down
	wasDown     bool      // the previous poll was fully down
	lastRefresh time.Time // start time of the last refresh poll
	firing      int       // carried into the snapshot across failed polls
	suppressed  int
}

// New validates the configuration and builds one Alertmanager client and one
// state tracker per target, then registers the metrics. It returns an error
// naming the target when a target has no URLs, when the client or tracker
// constructors reject the options, or when the metrics cannot be registered
// (for example two pollers built on one registry). Zero targets is valid:
// Run then just waits for its context.
func New(opts Options) (*Poller, error) {
	if opts.Config == nil {
		return nil, errors.New("poller: config is required")
	}
	cfg := opts.Config
	if cfg.Mode != state.ModeClassic && cfg.Mode != state.ModeFork {
		return nil, fmt.Errorf("poller: unknown mode %q, want %q or %q", cfg.Mode, state.ModeClassic, state.ModeFork)
	}
	if cfg.ResolveAfter < 1 {
		return nil, fmt.Errorf("poller: resolve_after must be at least 1, got %d", cfg.ResolveAfter)
	}

	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}

	targets := make([]*targetWorker, 0, len(cfg.Targets))
	for i := range cfg.Targets {
		w, err := newTargetWorker(cfg, &cfg.Targets[i], opts.UserAgent, logger)
		if err != nil {
			return nil, err
		}
		targets = append(targets, w)
	}

	metrics, err := newPollMetrics(opts.Registry, workerNames(targets))
	if err != nil {
		return nil, err
	}

	return &Poller{
		logger:    logger,
		events:    opts.Events,
		reconcile: opts.Reconcile,
		now:       now,
		metrics:   metrics,
		targets:   targets,
	}, nil
}

// workerNames lists the target names in configuration order.
func workerNames(targets []*targetWorker) []string {
	names := make([]string, len(targets))
	for i, w := range targets {
		names[i] = w.name
	}
	return names
}

// newTargetWorker builds the client, label merger and tracker of one target;
// every error names the target.
func newTargetWorker(cfg *config.Config, t *config.Target, userAgent string, logger *slog.Logger) (*targetWorker, error) {
	if len(t.URLs) == 0 {
		return nil, fmt.Errorf("poller: target %q: at least one url is required", t.Name)
	}
	if t.PollInterval.Duration <= 0 {
		// Guard the ticker: config validation and defaults normally fill
		// the interval, but the poller must never panic on a hand-built
		// configuration.
		return nil, fmt.Errorf("poller: target %q: poll_interval must be positive, got %s", t.Name, t.PollInterval.Duration)
	}
	client, err := alertmanager.New(alertmanager.Options{
		URLs:               t.URLs,
		Username:           t.Username,
		Password:           t.Password,
		BearerToken:        t.BearerToken,
		Headers:            t.Headers,
		CAFile:             t.CAFile,
		InsecureSkipVerify: t.InsecureSkipVerify,
		ServerName:         t.ServerName,
		Timeout:            t.Timeout.Duration,
		Filter:             t.Filter,
		UserAgent:          userAgent,
	})
	if err != nil {
		return nil, fmt.Errorf("poller: target %q: %w", t.Name, err)
	}
	merger, err := targetLabelMerger(t, cfg.Labels, logger)
	if err != nil {
		return nil, fmt.Errorf("poller: target %q: %w", t.Name, err)
	}
	tracker, err := state.NewTracker(state.Options{Mode: cfg.Mode, ResolveAfter: cfg.ResolveAfter})
	if err != nil {
		return nil, fmt.Errorf("poller: target %q: %w", t.Name, err)
	}

	w := &targetWorker{
		name:     t.Name,
		client:   client,
		merger:   merger,
		tracker:  tracker,
		interval: t.PollInterval.Duration,
		refresh:  cfg.RefreshInterval.Duration,
	}
	w.snapshot.Store(initialStatus(t))
	empty := []alertmanager.Alert{}
	w.alerts.Store(&empty)
	return w, nil
}

// targetLabelMerger builds the label merger of one target: the global labels
// overlaid with the target labels (the target value wins on a name
// collision), and the conflict policy of the target. Config validation and
// defaults normally fill the policy, but the poller must never panic on a
// hand-built configuration, so an unknown policy is an error.
func targetLabelMerger(t *config.Target, global map[string]string, logger *slog.Logger) (*labels.Merger, error) {
	merged := make(map[string]string, len(global)+len(t.Labels))
	maps.Copy(merged, global)
	maps.Copy(merged, t.Labels)
	merger, err := labels.NewMerger(labels.Config{Labels: merged, Conflict: t.LabelConflict}, logger)
	if err != nil {
		// NewMerger errors already start with the "labels: " prefix; wrapping
		// would show the user a doubled "labels: labels:".
		return nil, err
	}
	return merger, nil
}

// initialStatus builds the pre-first-poll snapshot: every URL unknown, no
// poll recorded yet.
func initialStatus(t *config.Target) *Status {
	s := &Status{Target: t.Name, URLs: make([]URLStatus, len(t.URLs))}
	for i, u := range t.URLs {
		s.URLs[i] = URLStatus{URL: u, State: URLUnknown}
	}
	return s
}

// Run starts one goroutine per target and blocks until ctx is done and every
// target goroutine has returned. With zero targets it just waits for ctx.
func (p *Poller) Run(ctx context.Context) {
	if len(p.targets) == 0 {
		<-ctx.Done()
		return
	}
	var wg sync.WaitGroup
	for _, w := range p.targets {
		wg.Add(1)
		go func(w *targetWorker) {
			defer wg.Done()
			w.run(ctx, p)
		}(w)
	}
	wg.Wait()
}

// Statuses returns a copy of the status snapshot of every target, sorted by
// target name. The copies are deep enough that mutating a returned value
// never changes what the next call returns.
func (p *Poller) Statuses() []Status {
	out := make([]Status, 0, len(p.targets))
	for _, w := range p.targets {
		out = append(out, w.snapshot.Load().clone())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Target < out[j].Target })
	return out
}

// Alerts returns the alert snapshot of one target: the alerts that were
// present after the last successful poll, with the final labels applied and
// the pristine Alertmanager labels and fingerprint in the source fields,
// sorted by relayed fingerprint (the tracker's Present order). A failed poll
// never replaces the snapshot: the caller keeps seeing the last known alert
// set, the same rule the status snapshot follows. Before the first
// successful poll the snapshot is an empty slice.
//
// The slice is returned as it is stored and is replaced wholesale by the
// next successful poll, so callers must treat it as read-only: reading is
// safe from any goroutine, mutating is not.
func (p *Poller) Alerts(target string) ([]alertmanager.Alert, bool) {
	w, ok := p.worker(target)
	if !ok {
		return nil, false
	}
	return *w.alerts.Load(), true
}

// Client returns the Alertmanager client of one target, for the silence
// calls of the API handlers. *alertmanager.Client is safe for concurrent
// use: the handlers share it with the target's polling goroutine. Unknown
// targets report false.
func (p *Poller) Client(target string) (*alertmanager.Client, bool) {
	w, ok := p.worker(target)
	if !ok {
		return nil, false
	}
	return w.client, true
}

// worker finds the target worker by name.
func (p *Poller) worker(target string) (*targetWorker, bool) {
	for _, w := range p.targets {
		if w.name == target {
			return w, true
		}
	}
	return nil, false
}

// run polls immediately and then on every interval tick until ctx is done.
func (w *targetWorker) run(ctx context.Context, p *Poller) {
	if ctx.Err() != nil {
		return
	}
	w.poll(ctx, p)
	if ctx.Err() != nil {
		return
	}
	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.poll(ctx, p)
		}
	}
}

// poll performs one cycle: fetch, record metrics, update the tracker on
// success (never on a full outage, FR-T3) and publish the snapshot.
func (w *targetWorker) poll(ctx context.Context, p *Poller) {
	start := p.now()
	result, err := w.client.Alerts(ctx)
	if ctx.Err() != nil {
		// The run context was cancelled while this poll was in flight: this
		// is shutdown, not an outage. Record nothing - no metrics, no
		// tracker call, no snapshot - so the published values stay those of
		// the last completed poll.
		return
	}
	duration := p.now().Sub(start)

	answered := 0
	urls := make([]URLStatus, len(result.Endpoints))
	for i, e := range result.Endpoints {
		if e.Err != nil {
			urls[i] = URLStatus{URL: e.URL, State: URLDown, Error: e.Err.Error()}
			continue
		}
		urls[i] = URLStatus{URL: e.URL, State: URLUp}
		answered++
	}
	up := answered > 0

	outcome := ResultError
	switch {
	case answered == len(result.Endpoints) && answered > 0:
		outcome = ResultSuccess
	case answered > 0:
		outcome = ResultPartial
	}
	p.metrics.record(w.name, outcome, duration)
	p.metrics.setUp(w.name, up)

	status := &Status{
		Target:       w.name,
		URLs:         urls,
		Up:           up,
		LastPoll:     start,
		LastDuration: duration,
		Firing:       w.firing,
		Suppressed:   w.suppressed,
	}

	if err != nil {
		// Every URL is down: the alert state must not change (FR-T3), so
		// the tracker is not called and no events are emitted.
		w.failures++
		status.ConsecutiveFailures = w.failures
		status.LastError = err.Error()
		w.logDown(p.logger, errTexts(result.Endpoints))
	} else {
		if w.wasDown {
			p.logger.Info("target is back up", "target", w.name, "failures", w.failures)
		}
		w.wasDown = false
		w.failures = 0
		w.applySuccessfulPoll(start, result.Alerts, status, p)
	}

	w.snapshot.Store(status)

	// The reconciliation step runs inline, on the successful branch only,
	// while the run context is alive (shutdown must not record
	// reconciliation work): see the Options comment for the ordering
	// contract.
	if err == nil && p.reconcile != nil && ctx.Err() == nil {
		p.reconcile(ctx, w.name, w.tracker.TrackedFingerprints, func(batch []state.Event) {
			if len(batch) == 0 || p.events == nil {
				return
			}
			p.events(w.name, batch)
		})
	}
}

// applySuccessfulPoll decorates the alerts with the configured labels (when
// any are configured), feeds the tracker, emits events and fills the
// counting fields of the snapshot.
func (w *targetWorker) applySuccessfulPoll(start time.Time, alerts []alertmanager.Alert, status *Status, p *Poller) {
	if w.merger.Configured() {
		// The labels are applied BEFORE the state machine, so the tracker
		// compares content on the final label set and every event carries it.
		alerts = w.merger.ApplyBatch(w.name, alerts)
	}
	refresh := w.refresh > 0 && start.Sub(w.lastRefresh) >= w.refresh
	if refresh {
		w.lastRefresh = start
	}
	batch := w.tracker.Apply(state.Poll{Time: start, Alerts: alerts, Refresh: refresh})
	firing, suppressed := w.tracker.Counts()
	w.firing, w.suppressed = firing, suppressed
	status.Firing, status.Suppressed = firing, suppressed

	// Publish the alert snapshot on the same success path as the counts:
	// Present is exactly the set Counts() totals, with the final labels and
	// the source fields the merger recorded.
	present := w.tracker.Present()
	w.alerts.Store(&present)

	if len(batch) == 0 {
		return
	}
	if p.events != nil {
		p.events(w.name, batch)
	}
	counts := make(map[string]int, len(batch))
	for _, e := range batch {
		counts[e.Status]++
	}
	p.logger.Debug("events batch", "target", w.name, "counts", counts)
}

// logDown logs the transition to a fully down target at Warn and repeated
// failures at Debug.
func (w *targetWorker) logDown(logger *slog.Logger, urlErrors []string) {
	if !w.wasDown {
		logger.Warn("target is down", "target", w.name, "url_errors", urlErrors)
	} else {
		logger.Debug("target is still down", "target", w.name, "consecutive_failures", w.failures, "url_errors", urlErrors)
	}
	w.wasDown = true
}

// errTexts renders the per-URL errors of a poll for logs; the URL is
// included because the error text alone (e.g. "unexpected status 500") does
// not identify the member.
func errTexts(endpoints []alertmanager.EndpointResult) []string {
	out := make([]string, 0, len(endpoints))
	for _, e := range endpoints {
		if e.Err != nil {
			out = append(out, e.URL+": "+e.Err.Error())
		}
	}
	return out
}
