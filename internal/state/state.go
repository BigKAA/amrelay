// Package state implements the per-target alert state machine: it turns the
// alert list of every successful poll into one batch of events for the
// dispatcher.
//
// One Tracker follows the alerts of one target. Every alert is classified as
// firing or, in fork mode when status.silencedBy is not empty, suppressed;
// status.state and inhibition never change the classification. In classic
// mode silences are ignored and every alert stays firing. An alert absent
// from resolve_after consecutive successful polls is resolved, unless a
// present twin shares its relayed fingerprint (the override conflict policy
// of the configured labels collapses twins onto one fingerprint), in which
// case the survivor is re-sent so Keep keeps showing the alert; failed polls
// never reach the tracker, so failures need no counting here. Appearance,
// status change and content change (labels, annotations, startsAt,
// generatorURL - endsAt is excluded because Alertmanager rewrites it on
// every send) each produce exactly one event. A poll flagged as Refresh
// re-sends every alert currently present so Keep updates lastReceived.
//
// Concurrency: a Tracker is NOT safe for concurrent use. One goroutine owns
// one Tracker (the poller of the target); the same goroutine copies Counts()
// into its own lock-free snapshot for telemetry.
package state

import (
	"fmt"
	"sort"
	"time"

	"github.com/BigKAA/amrelay/internal/alertmanager"
)

// Event statuses carried by Event.Status.
const (
	StatusFiring     = "firing"
	StatusSuppressed = "suppressed"
	StatusResolved   = "resolved"
)

// Relay modes accepted by Options.Mode, mirroring config.Mode.
const (
	ModeClassic = "classic"
	ModeFork    = "fork"
)

// Event is one state transition of one alert; the dispatcher builds the Keep
// payload from it.
type Event struct {
	// Status is the new status: firing, suppressed or resolved.
	Status string
	// Alert is the alert the event is about. For a resolved event it is the
	// last known alert with EndsAt set to DetectedAt and the status block
	// kept as last seen.
	Alert alertmanager.Alert
	// DetectedAt is the time of the poll that produced the event.
	DetectedAt time.Time
}

// Poll is one successful poll of a target, fed into the tracker. A failed
// poll (all URLs down) is never fed: the tracker only sees successful polls
// and keeps the previous state untouched in the meantime.
type Poll struct {
	// Time is the poll time; zero means now (Options.Now or time.Now).
	Time time.Time
	// Alerts is the union over the successful URLs, in configured URL order
	// (the client's union order, not the order in which the responses
	// arrived).
	Alerts []alertmanager.Alert
	// Refresh marks a periodic re-send: every alert present in this poll is
	// re-emitted with its current status, so Keep updates lastReceived.
	Refresh bool
}

// Options configures a Tracker.
type Options struct {
	// Mode is the relay mode: "classic" or "fork"; required.
	Mode string
	// ResolveAfter is the number of consecutive successful polls an alert
	// may stay absent before it is resolved; at least 1.
	ResolveAfter int
	// Now is the clock used when Poll.Time is zero; nil means time.Now.
	Now func() time.Time
}

// entry is the tracked state of one alert.
type entry struct {
	alert   alertmanager.Alert // last known alert
	status  string             // firing or suppressed
	missing int                // consecutive polls the alert was absent from
}

// Tracker keeps the alert state of one target and turns polls into event
// batches. It is not safe for concurrent use; see the package comment.
type Tracker struct {
	mode         string
	resolveAfter int
	now          func() time.Time
	entries      map[string]*entry
}

// NewTracker validates the options and builds a tracker.
func NewTracker(opts Options) (*Tracker, error) {
	if opts.Mode != ModeClassic && opts.Mode != ModeFork {
		return nil, fmt.Errorf("state: unknown mode %q, want %q or %q", opts.Mode, ModeClassic, ModeFork)
	}
	if opts.ResolveAfter < 1 {
		return nil, fmt.Errorf("state: resolve_after must be at least 1, got %d", opts.ResolveAfter)
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	return &Tracker{
		mode:         opts.Mode,
		resolveAfter: opts.ResolveAfter,
		now:          now,
		entries:      make(map[string]*entry),
	}, nil
}

// Apply feeds one successful poll and returns the events of this cycle as
// one batch: present-alert events in poll order first, then the events of
// the resolution phase sorted by key. It returns nil when nothing changed.
//
// The resolution phase normally emits one resolved event per absent alert
// that reached ResolveAfter. An alert decorated by the labels merger can
// share its relayed fingerprint with a present twin (two Alertmanager alerts
// that the override policy collapsed into one final label set): Keep
// deduplicates by the fingerprint, so a resolved event would mark the alert
// resolved while the twin still fires and nothing would re-send it. In that
// case the tracker emits no resolved event and re-sends the surviving twin
// with its current status and alert instead - unless the survivor already
// produced an event in this cycle, then nothing extra is emitted. Raw
// undecorated alerts are unaffected: Alertmanager fingerprints are unique
// per label set, so no present entry shares one.
//
// Apply runs in O(number of polled alerts) plus one pass over the tracked
// entries; no nested loops per polled alert. The survivor lookup is built
// once, lazily on the first resolution of the cycle.
func (t *Tracker) Apply(poll Poll) []Event {
	now := poll.Time
	if now.IsZero() {
		now = t.now()
	}

	events := make([]Event, 0, len(poll.Alerts))
	present := make(map[string]struct{}, len(poll.Alerts))
	// emitted holds the keys that already produced an event in this poll; it
	// is built lazily on the first emission. The refresh re-send uses it to
	// avoid double-emitting, and the resolution phase uses it so a step-1
	// event and a survivor re-send never double-emit for the same key.
	var emitted map[string]struct{}
	noteEmitted := func(key string) {
		if emitted == nil {
			emitted = make(map[string]struct{}, len(poll.Alerts))
		}
		emitted[key] = struct{}{}
	}

	for _, alert := range poll.Alerts {
		key := alert.Key()
		present[key] = struct{}{}
		status := t.classify(alert)

		e, known := t.entries[key]
		if !known {
			t.entries[key] = &entry{alert: alert, status: status}
			events = append(events, Event{Status: status, Alert: alert, DetectedAt: now})
			noteEmitted(key)
			continue
		}

		e.missing = 0
		switch {
		case e.status != status:
			// A status change; a simultaneous content change is covered by
			// this same single event.
			events = append(events, Event{Status: status, Alert: alert, DetectedAt: now})
			noteEmitted(key)
		case !e.alert.SameContent(alert):
			events = append(events, Event{Status: status, Alert: alert, DetectedAt: now})
			noteEmitted(key)
		default:
			if poll.Refresh {
				if _, done := emitted[key]; !done {
					events = append(events, Event{Status: e.status, Alert: alert, DetectedAt: now})
					noteEmitted(key)
				}
			}
		}
		// The fresh alert becomes the last known one even when no event was
		// emitted, so a later resolved event carries the freshest labels.
		e.alert = alert
		e.status = status
	}

	// Absent alerts: count the miss and resolve when the threshold is
	// reached; alerts still in the countdown emit nothing. A resolving entry
	// whose relayed fingerprint is shared with a present twin is replaced by
	// a re-send of the survivor (see the doc comment). Resolved events and
	// survivor re-sends share one buffer sorted by key: their keys are
	// disjoint (absent versus present entries), so the order is total and
	// deterministic.
	type deferredEvent struct {
		key   string
		event Event
	}
	var deferred []deferredEvent
	var survivorByFingerprint map[string]string
	for key, e := range t.entries {
		if _, ok := present[key]; ok {
			continue
		}
		e.missing++
		if e.missing < t.resolveAfter {
			continue
		}
		if e.alert.Fingerprint != "" {
			if survivorByFingerprint == nil {
				survivorByFingerprint = presentByRelayedFingerprint(t.entries, present)
			}
			if sKey, shared := survivorByFingerprint[e.alert.Fingerprint]; shared {
				if _, done := emitted[sKey]; !done {
					s := t.entries[sKey]
					deferred = append(deferred, deferredEvent{
						key:   sKey,
						event: Event{Status: s.status, Alert: s.alert, DetectedAt: now},
					})
					noteEmitted(sKey)
				}
				delete(t.entries, key)
				continue
			}
		}
		alert := e.alert
		alert.EndsAt = now
		deferred = append(deferred, deferredEvent{
			key:   key,
			event: Event{Status: StatusResolved, Alert: alert, DetectedAt: now},
		})
		delete(t.entries, key)
	}
	sort.Slice(deferred, func(i, j int) bool { return deferred[i].key < deferred[j].key })
	for _, d := range deferred {
		events = append(events, d.event)
	}

	if len(events) == 0 {
		return nil
	}
	return events
}

// presentByRelayedFingerprint maps the relayed fingerprint of every present
// entry to the smallest such entry key, so the survivor is chosen
// deterministically when several present entries share one fingerprint. It
// is built once per Apply cycle on the first resolution. Entries with an
// empty relayed fingerprint are skipped: raw alerts with a hand-made empty
// fingerprint are distinct alerts even when the field matches, and raw alert
// resolution must stay unchanged.
func presentByRelayedFingerprint(entries map[string]*entry, present map[string]struct{}) map[string]string {
	owners := make(map[string]string, len(present))
	for key := range present {
		fp := entries[key].alert.Fingerprint
		if fp == "" {
			continue
		}
		if prev, ok := owners[fp]; !ok || key < prev {
			owners[fp] = key
		}
	}
	return owners
}

// classify maps an alert to its relayed status: suppressed only in fork mode
// with an active silence (status.silencedBy not empty), firing otherwise.
// status.state and inhibition never change the classification, and classic
// mode never suppresses.
func (t *Tracker) classify(alert alertmanager.Alert) string {
	if t.mode == ModeFork && len(alert.Status.SilencedBy) > 0 {
		return StatusSuppressed
	}
	return StatusFiring
}

// Counts returns the numbers of firing and suppressed alerts in the current
// state. Alerts in the missing countdown (absent from the latest poll but
// not resolved yet) are not counted: they are on their way to resolved, so
// Counts plus the countdown entries always equals Len.
func (t *Tracker) Counts() (firing, suppressed int) {
	for _, e := range t.entries {
		if e.missing != 0 {
			continue
		}
		switch e.status {
		case StatusFiring:
			firing++
		case StatusSuppressed:
			suppressed++
		}
	}
	return firing, suppressed
}

// Len returns the number of tracked alerts, including the ones in the
// missing countdown. Later phases use it for status reporting; the tests
// use it to pin the tracker invariants.
func (t *Tracker) Len() int { return len(t.entries) }

// Lookup returns the current alert and status of a key, including alerts in
// the missing countdown. The silence API of a later phase calls it to fetch
// the source labels of an alert by fingerprint when it builds the silence
// matchers.
//
// Keys are Alert.Key() values, that is the source fingerprint for decorated
// alerts; the silence flow of a later phase must look up by the DTO's
// sourceFingerprint, never by the relayed fingerprint.
func (t *Tracker) Lookup(key string) (alertmanager.Alert, string, bool) {
	e, ok := t.entries[key]
	if !ok {
		return alertmanager.Alert{}, "", false
	}
	return e.alert, e.status, true
}

// TrackedFingerprints returns the relayed fingerprints of every tracked
// alert as a fresh set: present alerts AND alerts still in the missing
// countdown. The reconciliation compares this set against the active alerts
// Keep reports; an alert that merely missed one poll must not be resolved by
// the reconciliation before resolve_after had its say, so the countdown
// entries count. Entries with an empty relayed fingerprint are skipped (the
// same rule presentByRelayedFingerprint applies): they cannot be matched
// against Keep fingerprints.
//
// The returned map is a fresh copy; mutating it never changes the tracker.
// Must be called from the goroutine that owns the tracker (see the package
// comment): the poller hands the method itself to the reconciliation step,
// which runs on that same goroutine.
func (t *Tracker) TrackedFingerprints() map[string]struct{} {
	out := make(map[string]struct{}, len(t.entries))
	for _, e := range t.entries {
		if e.alert.Fingerprint == "" {
			continue
		}
		out[e.alert.Fingerprint] = struct{}{}
	}
	return out
}

// Present returns the alerts currently present - the entries that are not
// in the missing countdown - as a fresh slice sorted by relayed
// fingerprint, the same set Counts() totals. The silence management API of
// fork mode reads it to resolve a fingerprint into an alert's original
// labels: decorated alerts carry their pristine Alertmanager labels in
// SourceLabels, raw alerts keep their labels in Labels. The alert values
// are copies; the label maps are shared with the tracker, so callers must
// not modify the returned alerts. Must be called from the goroutine that
// owns the tracker (see the package comment) - or on a published copy of
// the entries (the poller publishes one after every successful poll).
func (t *Tracker) Present() []alertmanager.Alert {
	out := make([]alertmanager.Alert, 0, len(t.entries))
	for _, e := range t.entries {
		if e.missing != 0 {
			continue
		}
		out = append(out, e.alert)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Fingerprint < out[j].Fingerprint })
	return out
}

// Reset drops the whole state without producing events. It is used when
// this replica stops owning the target (the replica coordination of a later
// phase hands the target over to another replica): the stale state must
// not come back as a burst of resolved events once the target is polled
// again.
func (t *Tracker) Reset() { clear(t.entries) }
