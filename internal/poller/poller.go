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
// Ownership: under a coordinator (Options.Coordinated) every target starts
// NOT owned and its goroutine waits. Acquired starts one ownership session:
// the tracker and the loop bookkeeping are reset, the snapshots are
// cleared, an owned pre-poll status is published, the OnAcquired hook runs
// inline (the reconciliation trigger of FR-R1), and the loop polls
// immediately and then on every tick, bound to a per-session context
// derived from the run context. Lost cancels the session: an in-flight
// poll returns at once and records nothing - no metrics, no tracker call,
// no snapshot. A session that ends while the run context is alive is a
// loss (FR-H5): the goroutine logs it, sets amrelay_up to 0, resets the
// tracker and publishes the unowned snapshot (Owned false, URLs unknown),
// then waits for the next Acquired. Events already handed to Events are
// never withdrawn: no resolved events on a loss, the reconciliation of the
// new owner closes what resolved during the handover. Shutdown cancels the
// run context and ends every goroutine without a loss record, exactly like
// the standalone mode.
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
	// Coordinated puts the poller under a replica coordinator: every
	// target starts NOT owned and its goroutine waits until the wiring
	// calls Acquired for it (the coordinator's Acquired hook). Lost ends
	// the ownership session. False, the default, keeps the standalone
	// behavior: every target is owned from construction and polls from the
	// first moment.
	Coordinated bool
	// OnAcquired is called on the target goroutine after the state reset
	// of a new ownership session and before its first poll; the wiring
	// hands the reconciliation Trigger here so the step runs on the first
	// successful poll after the acquisition (FR-R1). It must return
	// quickly. Used only when Coordinated is set. Optional.
	OnAcquired func(target string)
}

// Poller runs one polling loop per configured target.
type Poller struct {
	logger      *slog.Logger
	events      func(target string, batch []state.Event)
	reconcile   func(ctx context.Context, target string, tracked func() map[string]struct{}, emit func([]state.Event))
	now         func() time.Time
	metrics     *pollMetrics
	targets     []*targetWorker
	coordinated bool
}

// targetWorker is the per-target state: the client, label merger and tracker
// it owns, the published snapshots, and the loop bookkeeping owned by its
// goroutine.
type targetWorker struct {
	name         string
	urls         []string
	client       *alertmanager.Client
	merger       *labels.Merger
	lookupMerger func() *labels.Merger // fresh merger per concurrent lookup; see LookupAlerts
	tracker      *state.Tracker
	interval     time.Duration
	refresh      time.Duration
	onAcquired   func(target string)

	snapshot atomic.Pointer[Status]
	// alerts is the published alert snapshot: the present alerts after the
	// last successful poll, with final labels and source fields. It is
	// replaced wholesale, never mutated, and empty before the first success.
	alerts atomic.Pointer[[]alertmanager.Alert]

	// mu guards the ownership flags shared with the coordinator goroutines
	// (Acquired, Lost, Owns); the values below are never touched by the
	// target goroutine's polling work. owned starts false under a
	// coordinator and true in standalone mode.
	mu            sync.Mutex
	owned         bool
	wake          chan struct{}      // closed by the next ownership grant; always replaced open under mu
	sessionCancel context.CancelFunc // cancels the running ownership session; nil when none runs
	coordinated   bool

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
		w, err := newTargetWorker(cfg, &cfg.Targets[i], opts.UserAgent, logger, opts.Coordinated, opts.OnAcquired)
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
		logger:      logger,
		events:      opts.Events,
		reconcile:   opts.Reconcile,
		now:         now,
		metrics:     metrics,
		targets:     targets,
		coordinated: opts.Coordinated,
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
// every error names the target. coordinated and onAcquired set the ownership
// mode of the worker (see Options.Coordinated).
func newTargetWorker(cfg *config.Config, t *config.Target, userAgent string, logger *slog.Logger, coordinated bool, onAcquired func(target string)) (*targetWorker, error) {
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
	merger, lookupMerger, err := targetLabelMergers(t, cfg.Labels, logger)
	if err != nil {
		return nil, fmt.Errorf("poller: target %q: %w", t.Name, err)
	}
	tracker, err := state.NewTracker(state.Options{Mode: cfg.Mode, ResolveAfter: cfg.ResolveAfter})
	if err != nil {
		return nil, fmt.Errorf("poller: target %q: %w", t.Name, err)
	}

	w := &targetWorker{
		name:         t.Name,
		urls:         t.URLs,
		client:       client,
		merger:       merger,
		lookupMerger: lookupMerger,
		tracker:      tracker,
		interval:     t.PollInterval.Duration,
		refresh:      cfg.RefreshInterval.Duration,
		onAcquired:   onAcquired,
		coordinated:  coordinated,
		// Standalone mode owns every target from construction; under a
		// coordinator the target waits for Acquired.
		owned: !coordinated,
		wake:  make(chan struct{}),
	}
	w.snapshot.Store(w.initialStatus(!coordinated))
	empty := []alertmanager.Alert{}
	w.alerts.Store(&empty)
	return w, nil
}

// targetLabelMergers builds the label merger of one target plus a factory
// for the concurrent lookups of the silence API: the global labels overlaid
// with the target labels (the target value wins on a name collision), and
// the conflict policy of the target. Config validation and defaults normally
// fill the policy, but the poller must never panic on a hand-built
// configuration, so an unknown policy is an error.
func targetLabelMergers(t *config.Target, global map[string]string, logger *slog.Logger) (*labels.Merger, func() *labels.Merger, error) {
	merged := make(map[string]string, len(global)+len(t.Labels))
	maps.Copy(merged, global)
	maps.Copy(merged, t.Labels)
	merger, err := labels.NewMerger(labels.Config{Labels: merged, Conflict: t.LabelConflict}, logger)
	if err != nil {
		// NewMerger errors already start with the "labels: " prefix; wrapping
		// would show the user a doubled "labels: labels:".
		return nil, nil, err
	}
	// The lookup factory builds a fresh merger per call because a merger
	// keeps per-label conflict bookkeeping that is not safe for concurrent
	// use. The demoting logger turns its conflict warnings into Debug
	// records: the owning target goroutine already reports them at Warn,
	// and a non-owner lookup must stay quiet (see LookupAlerts). The
	// configuration is the one the poll merger already accepted, so
	// NewMerger cannot reject it here.
	lookup := func() *labels.Merger {
		m, _ := labels.NewMerger(labels.Config{Labels: merged, Conflict: t.LabelConflict}, slog.New(demoteWarnHandler{next: logger.Handler()}))
		return m
	}
	return merger, lookup, nil
}

// demoteWarnHandler rewrites every Warn record into a Debug record: Enabled
// consults the Debug level for Warn records, so a logger running at info
// filters the demoted conflicts out before they are rendered. It wraps the
// logger of the lookup merger only; the merger emits nothing but the
// conflict records, so the demotion cannot hide an unrelated warning.
type demoteWarnHandler struct {
	next slog.Handler
}

func (h demoteWarnHandler) Enabled(ctx context.Context, level slog.Level) bool {
	if level == slog.LevelWarn {
		// The record is going to be demoted in Handle, so the level check
		// must follow: a logger running at info would otherwise pass every
		// Warn through Enabled and render the demoted conflicts after all.
		return h.next.Enabled(ctx, slog.LevelDebug)
	}
	return h.next.Enabled(ctx, level)
}

func (h demoteWarnHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Level == slog.LevelWarn {
		r.Level = slog.LevelDebug
	}
	return h.next.Handle(ctx, r)
}

func (h demoteWarnHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return demoteWarnHandler{next: h.next.WithAttrs(attrs)}
}

func (h demoteWarnHandler) WithGroup(name string) slog.Handler {
	return demoteWarnHandler{next: h.next.WithGroup(name)}
}

// initialStatus builds the pre-poll snapshot: every URL unknown, no poll
// recorded yet; owned says whether this replica currently owns the target.
func (w *targetWorker) initialStatus(owned bool) *Status {
	s := &Status{Target: w.name, Owned: owned, URLs: make([]URLStatus, len(w.urls))}
	for i, u := range w.urls {
		s.URLs[i] = URLStatus{URL: u, State: URLUnknown}
	}
	return s
}

// Run starts one goroutine per target and blocks until ctx is done and every
// target goroutine has returned. With zero targets it just waits for ctx. In
// coordinated mode every goroutine waits for its ownership grant first, so
// Run returns promptly on shutdown also while targets are still unowned (no
// goroutine leak).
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
			if w.coordinated {
				w.runCoordinated(ctx, p)
			} else {
				w.pollLoop(ctx, p)
			}
		}(w)
	}
	wg.Wait()
}

// Acquired hands the ownership of the target to the poller (the coordinator's
// Acquired hook): the target goroutine starts a new ownership session with a
// full state reset and its first poll. It is safe to call from any goroutine,
// returns at once, never blocks, and is idempotent. Unknown targets are
// no-ops.
func (p *Poller) Acquired(target string) {
	w, ok := p.worker(target)
	if !ok {
		return
	}
	w.acquire()
}

// Lost revokes the ownership of the target (the coordinator's Lost hook): the
// running ownership session is cancelled, an in-flight poll returns at once
// and records nothing, and the target goroutine clears the state and waits
// for the next Acquired. It is safe to call from any goroutine, returns at
// once, never blocks, and is idempotent. Unknown targets are no-ops. In
// standalone mode (Options.Coordinated false) it is a no-op: the standalone
// poller owns every target from construction and no coordinator exists that
// could revoke it.
func (p *Poller) Lost(target string) {
	w, ok := p.worker(target)
	if !ok {
		return
	}
	w.lose()
}

// Owns reports whether this replica currently owns the target. An unknown
// target reports false.
func (p *Poller) Owns(target string) bool {
	w, ok := p.worker(target)
	if !ok {
		return false
	}
	return w.Owns()
}

// acquire records the ownership grant and wakes the target goroutine. The
// wake channel is always replaced open under mu before the snapshot is
// closed, so repeated grants can never close an already closed channel.
func (w *targetWorker) acquire() {
	w.mu.Lock()
	if w.owned {
		w.mu.Unlock()
		return // idempotent
	}
	w.owned = true
	wake := w.wake
	w.wake = make(chan struct{})
	w.mu.Unlock()
	close(wake)
}

// lose records the ownership revocation and cancels the running ownership
// session, so an in-flight poll returns at once and records nothing. When no
// session runs (the grant has not been picked up yet, or the goroutine is
// between sessions) there is nothing to cancel: the goroutine observes
// owned=false on its next pass. In standalone mode it is a no-op: the
// standalone poller owns every target from construction and no coordinator
// exists that could revoke it, so a stray Lost must not flip the ownership.
func (w *targetWorker) lose() {
	w.mu.Lock()
	if !w.owned || !w.coordinated {
		w.mu.Unlock()
		return // idempotent; standalone never loses
	}
	w.owned = false
	cancel := w.sessionCancel
	w.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// Owns reads the ownership flag; safe from any goroutine.
func (w *targetWorker) Owns() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.owned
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

// LookupAlerts answers the alerts question for the silence API from the
// role this replica currently has for the target. The owner reports its
// published snapshot without I/O. Right after a grant that snapshot is
// still empty: until the first successful poll of the new session the
// owner answers an empty list (so a fingerprint create reports the unknown
// fingerprint 404) where a non-owner would fetch fresh - a one-poll window
// every ownership handover passes through. A replica that does not own the
// target (not owned yet, or lost) fetches fresh from Alertmanager with the
// REQUEST context, so the caller's disconnect and the body deadlines
// apply, and applies the configured labels through a merger built for this
// call: the target goroutine's merger keeps per-label conflict bookkeeping
// that is not safe for concurrent use, and on this path conflicts are
// logged at Debug because the owner already reports them at Warn. The
// result carries the snapshot shape: final labels, the source fields,
// sorted by relayed fingerprint. An error comes back only when every URL
// of the target is unreachable (the handler maps it to an upstream
// answer); an unknown target reports false with no error. The lookup never
// touches the tracker or the published snapshots.
//
// The ownership flag and the snapshot pointer are read together under the
// worker mutex, so an owner answer is never the post-loss empty snapshot:
// a loss that completed before the read has already flipped the flag and
// the lookup takes the fetch path, while a loss that completes after it
// cannot erase the snapshot the caller just read. Holding w.mu for the two
// reads never blocks anyone: the snapshot stores are atomic pointers
// outside the mutex, and the target goroutine takes w.mu only for flag and
// handle updates.
func (p *Poller) LookupAlerts(ctx context.Context, target string) ([]alertmanager.Alert, bool, error) {
	w, ok := p.worker(target)
	if !ok {
		return nil, false, nil
	}
	w.mu.Lock()
	owned := w.owned
	snapshot := w.alerts.Load()
	w.mu.Unlock()
	if owned && snapshot != nil {
		return *snapshot, true, nil
	}
	result, err := w.client.Alerts(ctx)
	if err != nil {
		return nil, true, err
	}
	alerts := result.Alerts
	if m := w.lookupMerger(); m.Configured() {
		alerts = m.ApplyBatch(w.name, alerts)
	}
	sort.Slice(alerts, func(i, j int) bool { return alerts[i].Fingerprint < alerts[j].Fingerprint })
	return alerts, true, nil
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

// runCoordinated serves one target under a coordinator: wait for the
// ownership grant, run one session per ownership span, and clear the state
// after every loss. Shutdown (the run context done) ends the loop without a
// loss record and without a goroutine leak, also while the target is still
// unowned.
func (w *targetWorker) runCoordinated(ctx context.Context, p *Poller) {
	for ctx.Err() == nil {
		w.mu.Lock()
		owned := w.owned
		wake := w.wake
		w.mu.Unlock()

		if !owned {
			select {
			case <-ctx.Done():
				return
			case <-wake:
				// The grant may already be gone (a quick Lost after
				// Acquired): the loop re-reads the flag.
			}
		}

		if !w.runSession(ctx, p) {
			// The loss arrived before the session registered: the owned span
			// never touched any state, so there is nothing to log or clear.
			continue
		}
		if ctx.Err() != nil {
			// The session ended because the process stops: no reset, no
			// loss log, exactly like the standalone shutdown.
			return
		}
		// A session that ends while the run context is alive is a loss
		// (FR-H5): clear the state and wait for the next grant.
		w.clearAfterLoss(p)
	}
}

// runSession runs one ownership session: it registers the per-session
// context first (so a Lost that arrives from now on cancels it), then resets
// the state, publishes the owned pre-poll snapshot, calls OnAcquired, and
// polls until the session context is cancelled. It reports whether a session
// actually ran: a loss that arrives between the ownership decision and the
// registration ends the target's owned span before any state was touched,
// and the caller must not log or clear for it.
func (w *targetWorker) runSession(runCtx context.Context, p *Poller) bool {
	sessionCtx, cancel := context.WithCancel(runCtx)
	w.mu.Lock()
	w.sessionCancel = cancel
	owned := w.owned
	w.mu.Unlock()
	if !owned {
		// The loss arrived before the session registered: clear the handle
		// under the same mutex that published it (the field promises nil when
		// no session runs), release the context, and report the consumed
		// grant so the caller does not log or clear for it.
		w.mu.Lock()
		w.sessionCancel = nil
		w.mu.Unlock()
		cancel()
		return false
	}
	defer func() {
		w.mu.Lock()
		w.sessionCancel = nil
		w.mu.Unlock()
		// Release the context resources even when the run context did the
		// cancelling.
		cancel()
	}()

	// Session start: everything a previous ownership produced is dropped
	// before the first poll. The tracker is NOT thread-safe; every access
	// stays on this goroutine.
	w.resetSessionState()
	w.snapshot.Store(w.initialStatus(true))
	if w.onAcquired != nil {
		// Runs before the first poll, so the forced reconciliation step it
		// triggers (FR-R1) sees the fresh state of this session.
		w.onAcquired(w.name)
	}
	w.pollLoop(sessionCtx, p)
	return true
}

// clearAfterLoss drops everything the lost ownership session produced and
// publishes the unowned state. It runs on the target goroutine right after a
// session ended while the run context is alive (FR-H5, the state part of the
// loss; the Lease part belongs to the coordinator).
func (w *targetWorker) clearAfterLoss(p *Poller) {
	p.logger.Warn("ownership lost; target state cleared", "target", w.name)
	p.metrics.setUp(w.name, false)
	w.resetSessionState()
	w.snapshot.Store(w.initialStatus(false))
}

// resetSessionState drops the tracker state, the loop bookkeeping and the
// alert snapshot of the previous ownership without emitting events: events
// already handed out are never withdrawn, and what resolved during the
// handover is closed by the reconciliation of the new owner.
func (w *targetWorker) resetSessionState() {
	w.tracker.Reset()
	w.failures = 0
	w.wasDown = false
	w.lastRefresh = time.Time{}
	w.firing, w.suppressed = 0, 0
	empty := []alertmanager.Alert{}
	w.alerts.Store(&empty)
}

// pollLoop polls immediately and then on every interval tick until ctx is
// done. Standalone mode calls it with the run context; a coordinated
// ownership session calls it with its session context, so Lost ends the loop
// and Run ends on shutdown.
func (w *targetWorker) pollLoop(ctx context.Context, p *Poller) {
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
		// The context of this poll (the ownership session or, in standalone
		// mode, the run) was cancelled while the poll was in flight: this is
		// shutdown or a loss, not an outage. Record nothing - no metrics, no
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
		Target: w.name,
		// A poll only runs while the target is owned: standalone owns from
		// construction, a coordinated poll is a session poll, and the loss
		// that cancels the session never records a snapshot.
		URLs:         urls,
		Owned:        true,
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
	// while the poll context is alive (shutdown and a lost ownership must
	// not record reconciliation work): see the Options comment for the
	// ordering contract.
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
