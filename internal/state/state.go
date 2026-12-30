// Package state implements the per-target alert state machine: it turns the
// alert list of every successful poll into one batch of events for the
// dispatcher.
//
// One Tracker follows the alerts of one target. Every alert is classified as
// firing or, in fork mode when status.silencedBy is not empty, suppressed;
// status.state and inhibition never change the classification. In classic
// mode silences are ignored and every alert stays firing. An alert absent
// from resolve_after consecutive successful polls is resolved; failed polls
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
// one batch: present-alert events in poll order first, then resolved events
// sorted by key. It returns nil when nothing changed.
//
// Apply runs in O(number of polled alerts) plus one pass over the tracked
// entries; no nested loops per polled alert.
func (t *Tracker) Apply(poll Poll) []Event {
	now := poll.Time
	if now.IsZero() {
		now = t.now()
	}

	events := make([]Event, 0, len(poll.Alerts))
	present := make(map[string]struct{}, len(poll.Alerts))
	// emitted holds the keys that already produced an event in this poll;
	// only Refresh polls need it, to avoid double-emitting.
	var emitted map[string]struct{}
	if poll.Refresh {
		emitted = make(map[string]struct{}, len(poll.Alerts))
	}

	for _, alert := range poll.Alerts {
		key := alert.Key()
		present[key] = struct{}{}
		status := t.classify(alert)

		e, known := t.entries[key]
		if !known {
			t.entries[key] = &entry{alert: alert, status: status}
			events = append(events, Event{Status: status, Alert: alert, DetectedAt: now})
			if emitted != nil {
				emitted[key] = struct{}{}
			}
			continue
		}

		e.missing = 0
		switch {
		case e.status != status:
			// A status change; a simultaneous content change is covered by
			// this same single event.
			events = append(events, Event{Status: status, Alert: alert, DetectedAt: now})
			if emitted != nil {
				emitted[key] = struct{}{}
			}
		case !e.alert.SameContent(alert):
			events = append(events, Event{Status: status, Alert: alert, DetectedAt: now})
			if emitted != nil {
				emitted[key] = struct{}{}
			}
		default:
			if poll.Refresh {
				if _, done := emitted[key]; !done {
					events = append(events, Event{Status: e.status, Alert: alert, DetectedAt: now})
					emitted[key] = struct{}{}
				}
			}
		}
		// The fresh alert becomes the last known one even when no event was
		// emitted, so a later resolved event carries the freshest labels.
		e.alert = alert
		e.status = status
	}

	// Absent alerts: count the miss and resolve when the threshold is
	// reached; alerts still in the countdown emit nothing.
	type resolvedEvent struct {
		key   string
		event Event
	}
	var resolved []resolvedEvent
	for key, e := range t.entries {
		if _, ok := present[key]; ok {
			continue
		}
		e.missing++
		if e.missing < t.resolveAfter {
			continue
		}
		alert := e.alert
		alert.EndsAt = now
		resolved = append(resolved, resolvedEvent{
			key:   key,
			event: Event{Status: StatusResolved, Alert: alert, DetectedAt: now},
		})
		delete(t.entries, key)
	}
	sort.Slice(resolved, func(i, j int) bool { return resolved[i].key < resolved[j].key })
	for _, r := range resolved {
		events = append(events, r.event)
	}

	if len(events) == 0 {
		return nil
	}
	return events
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
// missing countdown. The silence API of a later phase uses it to size and
// report the tracked state it works on.
func (t *Tracker) Len() int { return len(t.entries) }

// Lookup returns the current alert and status of a key, including alerts in
// the missing countdown. The silence API of a later phase calls it to fetch
// the source labels of an alert by fingerprint when it builds the silence
// matchers.
func (t *Tracker) Lookup(key string) (alertmanager.Alert, string, bool) {
	e, ok := t.entries[key]
	if !ok {
		return alertmanager.Alert{}, "", false
	}
	return e.alert, e.status, true
}

// Reset drops the whole state without producing events: use it when the
// tracker ownership is lost or the target is removed. The silence ownership
// handover of a later phase calls it for the same reason: once Keep owns the
// silences, the relay's stale state must not come back as a burst of
// resolved events.
func (t *Tracker) Reset() { clear(t.entries) }
