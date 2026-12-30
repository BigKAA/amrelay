// Package reconcile closes alerts that Keep still shows as active while
// Alertmanager no longer reports them (FR-R1): alerts that resolved while
// amrelay was not watching the target (restart, failover, downtime) and that
// Keep therefore still lists as firing, suppressed or acknowledged. The
// missing part of the picture comes from Keep itself: the step queries the
// active alerts of the target's provider, compares them with the relayed
// fingerprints the tracker currently holds, and emits one resolved event per
// orphan (Keep minus Alertmanager).
//
// Guards against a false resolved (FR-R2), which is the one irreversible
// mistake this step can make:
//
//   - If Alertmanager returned a non-empty snapshot (the tracker holds at
//     least one fingerprint) and NOT ONE of Keep's active alerts matched it,
//     the whole step is skipped with a warning. That shape is how a custom
//     Keep deduplication rule (alert correlation that renames fingerprints)
//     shows up; resolving everything then would be wrong.
//   - The tracked set includes alerts still in the missing countdown, so an
//     alert that merely missed one poll cannot be resolved by this step
//     before resolve_after had its say.
//   - Orphan fingerprints are sent back VERBATIM: Keep matches the resolved
//     event to its stored alert by fingerprint, so the reconstruction never
//     recomputes one. Keep failing its database lookup answers an empty
//     result, which produces no events - a safe failure mode.
//
// Known limitations, accepted for this phase:
//
//   - The FR-R2 guard is all-or-nothing: a custom Keep deduplication rule
//     that renames only PART of the fingerprints leaves enough overlap for
//     the guard to pass, and the alerts Keep stored under the renamed
//     fingerprints are then resolved although the alerts behind them still
//     fire in Alertmanager. Partial renaming cannot be told apart from a
//     legitimate provider state where most alerts aged out.
//   - While Keep answers queries but refuses event posts, the same orphans
//     are re-emitted on every attempt: Keep deduplicates them by
//     fingerprint, and the dispatcher owns the delivery retries and counts
//     them.
//   - The Keep statuses pending and maintenance are out of scope: the CEL
//     filter never matches them, so such alerts are never resolved by this
//     step.
//
// Scheduling: AfterPoll is handed to the poller (Options.Reconcile) and runs
// INLINE in the target goroutine right after a successful poll, so it sees
// exactly the tracker state that produced the poll events and its batches
// enter the same per-target event queue in order. It runs at the first
// successful poll, then every keep.reconcile_interval, after every Trigger
// call (the ownership hook of the later coordination phase), and one minute
// after a failed attempt. A slow Keep query therefore delays the next poll
// of that target; other targets are unaffected.
//
// Concurrency: one target goroutine calls AfterPoll; the only state shared
// with other goroutines is the per-target status snapshot published through
// an atomic pointer (readable by telemetry without locks, FR-O5) and the
// Prometheus metrics. Trigger only sets a flag under the target mutex and
// never waits on a running step.
package reconcile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/config"
	"github.com/BigKAA/amrelay/internal/keep"
	"github.com/BigKAA/amrelay/internal/state"
)

// reconcileRetryDelay is the wait before the step is retried after an
// attempt that ended in error. It is deliberately shorter than the default
// reconcile interval: a flapping Keep should recover within minutes, not
// wait for the next full round.
const reconcileRetryDelay = time.Minute

// reconcileBatchSize bounds the emitted batch: one resolved batch carries at
// most this many events, so a large orphan set cannot monopolize the target
// queue with one giant batch.
const reconcileBatchSize = 500

// Result values of Status.Result and the result label of the metric.
const (
	// ResultOK marks a completed comparison: orphaned alerts were resolved,
	// or there was nothing to resolve.
	ResultOK = "ok"
	// ResultSkipped marks the FR-R2 guard: Keep answered, but none of its
	// active alerts matched the tracked fingerprints, so no event was
	// emitted.
	ResultSkipped = "skipped"
	// ResultError marks a failed attempt: the Keep query errored, no event
	// was emitted, the step retries after reconcileRetryDelay.
	ResultError = "error"
)

// Disabled reasons carried by Status.DisabledReason.
const (
	// DisabledReasonNoProvider marks a target without keep.provider_id.
	DisabledReasonNoProvider = "keep.provider_id is not set"
	// DisabledReasonSwitchOff marks the global keep.reconcile_enabled=false.
	DisabledReasonSwitchOff = "reconcile_enabled is false"
)

// Options configures the reconciler.
type Options struct {
	// Config is the validated configuration; the keep section (reconcile
	// enabled flag and interval) and the target list (names and per-target
	// keep.provider_id) are used.
	Config *config.Config
	// Client queries Keep. Required while at least one target has
	// reconciliation enabled; every enabled target shares it (all targets
	// talk to the same Keep).
	Client *keep.Client
	// Registry receives the reconciler metrics; nil disables metrics.
	Registry prometheus.Registerer
	// Logger receives the reconciliation logs; nil uses slog.Default().
	Logger *slog.Logger
	// Now is the clock used for attempt times and gating; nil means
	// time.Now. For tests.
	Now func() time.Time
}

// Status is the reconciliation snapshot of one target (FR-O5), written by
// the target goroutine after every completed attempt and read by anyone
// without locks.
type Status struct {
	Target         string
	Enabled        bool
	DisabledReason string // empty when enabled
	LastAttempt    time.Time
	Result         string // ok | skipped | error | empty before the first attempt
	Reason         string // human-readable detail for skipped and error
	KeepAlerts     int    // active alerts Keep reported in the last attempt
	Matched        int    // Keep alerts found in the tracked set
	Resolved       int    // resolved events the last attempt emitted into the dispatcher queue (delivery and its drops are the dispatcher's business)
}

// targetState is the per-target state. The poller goroutine of the target
// owns the attempt flow; the mutex guards the bookkeeping against Trigger
// (another goroutine) and the snapshot serves lock-free readers.
type targetState struct {
	name           string
	providerID     string
	enabled        bool
	disabledReason string

	snapshot atomic.Pointer[Status]

	mu          sync.Mutex
	lastAttempt time.Time // start of the last completed attempt; zero before it
	result      string
	reason      string
	keepAlerts  int
	matched     int
	resolved    int
	triggered   bool // set by Trigger, consumed by the next due check
}

// Reconciler closes the alerts Keep still shows as active for targets whose
// Alertmanager no longer reports them. Build one per process; hand AfterPoll
// to the poller.
type Reconciler struct {
	logger   *slog.Logger
	client   *keep.Client
	interval time.Duration
	now      func() time.Time
	metrics  *reconcileMetrics
	targets  map[string]*targetState
	order    []*targetState // configuration order, sorted again in Statuses
}

// New validates the options and builds the reconciler: one disabled or
// enabled state per configured target and the pre-registered metric series
// of every reconciled target. It returns an error when the configuration is
// missing or unusable, when an enabled target exists without a Keep client,
// or when the metrics cannot be registered (for example two reconcilers
// built on one registry).
func New(opts Options) (*Reconciler, error) {
	if opts.Config == nil {
		return nil, errors.New("reconcile: config is required")
	}
	cfg := opts.Config
	if cfg.Keep.ReconcileInterval.Duration <= 0 {
		return nil, fmt.Errorf("reconcile: keep.reconcile_interval must be positive, got %s", cfg.Keep.ReconcileInterval.Duration)
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}

	globalEnabled := cfg.Keep.ReconcileOn()
	targets := make(map[string]*targetState, len(cfg.Targets))
	order := make([]*targetState, 0, len(cfg.Targets))
	reconciled := make([]string, 0, len(cfg.Targets))
	needClient := false
	for i := range cfg.Targets {
		t := cfg.Targets[i]
		st := &targetState{
			name:       t.Name,
			providerID: t.Keep.ProviderID,
		}
		switch {
		case !globalEnabled:
			st.enabled = false
			st.disabledReason = DisabledReasonSwitchOff
		case t.Keep.ProviderID == "":
			st.enabled = false
			st.disabledReason = DisabledReasonNoProvider
		default:
			st.enabled = true
			reconciled = append(reconciled, t.Name)
			needClient = true
		}
		st.snapshot.Store(&Status{
			Target:         st.name,
			Enabled:        st.enabled,
			DisabledReason: st.disabledReason,
		})
		targets[t.Name] = st
		order = append(order, st)
	}
	if needClient && opts.Client == nil {
		return nil, errors.New("reconcile: a keep client is required while a target has reconciliation enabled")
	}

	metrics, err := newReconcileMetrics(opts.Registry, reconciled)
	if err != nil {
		return nil, err
	}

	return &Reconciler{
		logger:   logger,
		client:   opts.Client,
		interval: cfg.Keep.ReconcileInterval.Duration,
		now:      now,
		metrics:  metrics,
		targets:  targets,
		order:    order,
	}, nil
}

// AfterPoll runs the reconciliation step of one target when it is due. The
// poller calls it from the target goroutine after every successful poll (see
// poller.Options.Reconcile); the tracking set and the emit function come
// from that same goroutine. Not due -> no I/O and no tracked() call.
func (r *Reconciler) AfterPoll(ctx context.Context, target string, tracked func() map[string]struct{}, emit func([]state.Event)) {
	st, ok := r.targets[target]
	if !ok || !st.enabled {
		return
	}
	if !r.due(st) {
		return
	}
	r.run(ctx, st, tracked, emit)
}

// Trigger makes the next successful poll of the target run the step
// immediately, whatever the interval says (the ownership hook of the later
// coordination phase: the replica that just acquired a target reconciles it
// at once). An unknown target is a no-op.
func (r *Reconciler) Trigger(target string) {
	st, ok := r.targets[target]
	if !ok || !st.enabled {
		return
	}
	st.mu.Lock()
	st.triggered = true
	st.mu.Unlock()
}

// due reports whether the step must run now and consumes the trigger flag.
// Every completed attempt updates lastAttempt, so the gates below are exact.
func (r *Reconciler) due(st *targetState) bool {
	now := r.now()
	st.mu.Lock()
	defer st.mu.Unlock()
	switch {
	case st.lastAttempt.IsZero():
		// Never ran: the first successful poll after start reconciles at
		// once. A Trigger that arrived before it is consumed here too -
		// the first attempt already honors it, and keeping the flag would
		// fire a second back-to-back run on the next poll.
		st.triggered = false
		return true
	case st.triggered:
		st.triggered = false
		return true
	case now.Sub(st.lastAttempt) >= r.interval:
		return true
	case st.result == ResultError && now.Sub(st.lastAttempt) >= reconcileRetryDelay:
		return true
	}
	return false
}

// run performs one attempt: query Keep, compare, emit resolved batches.
// Shutdown (ctx cancelled) records nothing; every other outcome is recorded.
func (r *Reconciler) run(ctx context.Context, st *targetState, tracked func() map[string]struct{}, emit func([]state.Event)) {
	attemptAt := r.now()
	logger := r.logger.With("target", st.name, "provider", st.providerID)

	alerts, err := r.client.ActiveAlerts(ctx, st.providerID)
	if ctx.Err() != nil && errors.Is(ctx.Err(), context.Canceled) {
		// The run context was CANCELLED while the query was in flight: this
		// is shutdown, not a failed attempt. Record nothing - not even the
		// attempt time - so the published status and the gating clock keep
		// the last completed attempt. Any other context state is not
		// shutdown: a run context whose deadline expired (or any other
		// context error) falls through to the error branch below and is
		// booked as a failed attempt.
		logger.Debug("reconciliation aborted by shutdown")
		return
	}
	if err != nil {
		// The error comes from the keep client, whose error discipline keeps
		// bodies and the API key out of the text.
		// Metric first, published state second: a reader that sees Result in
		// Statuses() must find the amrelay_reconcile_total sample exposed.
		r.metrics.add(st.name, ResultError)
		r.record(st, attemptAt, ResultError, err.Error(), 0, 0, 0)
		logger.Warn("reconciliation failed", "error", err.Error())
		return
	}

	// The tracked set is taken AFTER the query: this goroutine owns the
	// tracker, so nothing moved on the Alertmanager side meanwhile.
	trackedSet := tracked()

	keepSet := make(map[string]struct{}, len(alerts))
	byFingerprint := make(map[string]keep.Alert, len(alerts))
	for _, a := range alerts {
		if a.Fingerprint == "" {
			continue
		}
		keepSet[a.Fingerprint] = struct{}{}
		if _, seen := byFingerprint[a.Fingerprint]; !seen {
			byFingerprint[a.Fingerprint] = a
		}
	}
	matched := 0
	orphans := make([]string, 0, len(keepSet))
	for fp := range keepSet {
		if _, ok := trackedSet[fp]; ok {
			matched++
			continue
		}
		orphans = append(orphans, fp)
	}
	sort.Strings(orphans)

	// FR-R2: Alertmanager reports something, Keep reports something, and the
	// two do not overlap at all. That is how a custom Keep deduplication rule
	// shows up; resolving everything would be wrong, so the step backs off.
	if len(trackedSet) > 0 && len(keepSet) > 0 && matched == 0 {
		reason := fmt.Sprintf("none of %d active keep alerts matched the %d tracked fingerprints; a custom keep deduplication rule may be in place", len(keepSet), len(trackedSet))
		// Metric first, published state second (see the error branch above).
		r.metrics.add(st.name, ResultSkipped)
		r.record(st, attemptAt, ResultSkipped, reason, len(keepSet), matched, 0)
		logger.Warn("reconciliation skipped; no keep alert matches the tracked fingerprints",
			"keep_alerts", len(keepSet), "tracked", len(trackedSet))
		return
	}

	resolved := 0
	for start := 0; start < len(orphans); start += reconcileBatchSize {
		end := start + reconcileBatchSize
		if end > len(orphans) {
			end = len(orphans)
		}
		batch := make([]state.Event, 0, end-start)
		for _, fp := range orphans[start:end] {
			batch = append(batch, state.Event{
				Status:     state.StatusResolved,
				DetectedAt: attemptAt,
				Alert:      reconstructedAlert(byFingerprint[fp], attemptAt),
			})
		}
		emit(batch)
		resolved += len(batch)
	}

	// Metric first, published state second (see the error branch above).
	r.metrics.add(st.name, ResultOK)
	r.record(st, attemptAt, ResultOK, "", len(keepSet), matched, resolved)
	if resolved > 0 {
		logger.Info("reconciliation resolved alerts missing from alertmanager",
			"keep_alerts", len(keepSet), "matched", matched, "resolved", resolved)
	} else {
		logger.Debug("reconciliation found nothing to resolve",
			"keep_alerts", len(keepSet), "matched", matched)
	}
}

// record books a completed attempt in the target state and publishes a fresh
// status snapshot.
func (r *Reconciler) record(st *targetState, at time.Time, result, reason string, keepAlerts, matched, resolved int) {
	st.mu.Lock()
	st.lastAttempt = at
	st.result = result
	st.reason = reason
	st.keepAlerts = keepAlerts
	st.matched = matched
	st.resolved = resolved
	st.mu.Unlock()
	st.snapshot.Store(&Status{
		Target:         st.name,
		Enabled:        st.enabled,
		DisabledReason: st.disabledReason,
		LastAttempt:    at,
		Result:         result,
		Reason:         reason,
		KeepAlerts:     keepAlerts,
		Matched:        matched,
		Resolved:       resolved,
	})
}

// Statuses returns a copy of the reconciliation status of every configured
// target, sorted by target name. The snapshots are read through atomic
// pointers, so a running step never blocks the reader (FR-O5, FR-O3).
func (r *Reconciler) Statuses() []Status {
	out := make([]Status, 0, len(r.order))
	for _, st := range r.order {
		out = append(out, *st.snapshot.Load())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Target < out[j].Target })
	return out
}

// alertPayload is the subset of the stored payload object the reconstruction
// falls back to. In fork mode it is the small fork payload; in classic mode
// it is the webhook alert MINUS the keys the formatter popped out (labels,
// annotations, status/state, description, fingerprint), so in practice it
// still carries startsAt and generatorURL.
type alertPayload struct {
	StartsAt     *string `json:"startsAt"`
	GeneratorURL string  `json:"generatorURL"`
}

// reconstructedAlert rebuilds the last known Alertmanager alert of an orphan
// from what Keep stored: the original alert is gone from Alertmanager, so
// Keep's copy is the freshest source. EndsAt is the detection time (FR-C3):
// the alert ended when the absence was noticed, not when Keep last saw it.
// The labels are NOT run through the configured-labels merger - they are
// already the final set as Keep stored it: the lowercased keys of the
// formatter (which BuildFork lowercases again idempotently) plus the
// environment the pop removed, restored from the DTO field below.
func reconstructedAlert(a keep.Alert, now time.Time) alertmanager.Alert {
	var payload alertPayload
	if len(a.Payload) > 0 {
		// A malformed stored payload only loses the fallback fields; the
		// top-level DTO still reconstructs the alert.
		_ = json.Unmarshal(a.Payload, &payload)
	}

	labels := a.Labels
	if labels == nil {
		labels = map[string]string{}
	}
	// Environment round-trip: Keep's Prometheus formatter popped the
	// environment label into the DTO field on ingestion, so the stored
	// labels lack it. Put the value back when Keep reported one and the
	// labels do not already carry the key - safe in both modes (the
	// formatter pops it out again on ingestion; the fingerprint is never
	// recomputed).
	if a.Environment != "" {
		if _, ok := labels["environment"]; !ok {
			labels["environment"] = a.Environment
		}
	}
	annotations := a.Annotations
	if annotations == nil {
		annotations = map[string]string{}
	}

	startsAt := parseRFC3339(a.StartsAt)
	if startsAt.IsZero() {
		startsAt = parseRFC3339(payload.StartsAt)
	}
	generatorURL := a.GeneratorURL
	if generatorURL == "" {
		generatorURL = payload.GeneratorURL
	}

	return alertmanager.Alert{
		Labels:       labels,
		Annotations:  annotations,
		StartsAt:     startsAt,
		EndsAt:       now,
		GeneratorURL: generatorURL,
		// Keep matches the resolved event to its stored alert by the
		// fingerprint it holds, so the fingerprint must travel verbatim -
		// never recomputed from the labels.
		Fingerprint: a.Fingerprint,
		// The fork round-trip: keep the source fields exactly when Keep
		// returned them, nil/empty otherwise.
		SourceLabels:      a.SourceLabels,
		SourceFingerprint: a.SourceFingerprint,
	}
}

// parseRFC3339 parses an optional RFC 3339 timestamp; a nil, empty or
// malformed value yields the zero time.
func parseRFC3339(s *string) time.Time {
	if s == nil || *s == "" {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339, *s)
	if err != nil {
		return time.Time{}
	}
	return t
}
