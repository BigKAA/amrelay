// Tests for the per-target alert state machine: classification, transition
// events, the missing countdown, refresh re-sends and batch ordering.
// Everything uses a fixed clock, no real time is involved.
package state

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/alertmanager"
)

// baseTime is the fixed instant every test clock builds on.
var baseTime = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

// at returns baseTime plus the given minutes, so poll times grow
// monotonically with the step number.
func at(minutes int) time.Time { return baseTime.Add(time.Duration(minutes) * time.Minute) }

// alertOption mutates a test alert during construction.
type alertOption func(*alertmanager.Alert)

func withSilence(ids ...string) alertOption {
	return func(a *alertmanager.Alert) { a.Status.SilencedBy = ids }
}

func withState(state string) alertOption {
	return func(a *alertmanager.Alert) { a.Status.State = state }
}

func withLabel(name, value string) alertOption {
	return func(a *alertmanager.Alert) { a.Labels[name] = value }
}

func withAnnotation(name, value string) alertOption {
	return func(a *alertmanager.Alert) { a.Annotations[name] = value }
}

func withStartsAt(ts time.Time) alertOption {
	return func(a *alertmanager.Alert) { a.StartsAt = ts }
}

func withGeneratorURL(url string) alertOption {
	return func(a *alertmanager.Alert) { a.GeneratorURL = url }
}

func withEndsAt(ts time.Time) alertOption {
	return func(a *alertmanager.Alert) { a.EndsAt = ts }
}

// mkAlert builds an alert with the given fingerprint; every call returns
// fresh maps, so mutating one alert never touches another.
func mkAlert(fingerprint string, opts ...alertOption) alertmanager.Alert {
	a := alertmanager.Alert{
		Labels:       map[string]string{"alertname": "HighErrorRate", "instance": "web-1"},
		Annotations:  map[string]string{"summary": "summary " + fingerprint},
		StartsAt:     baseTime,
		EndsAt:       baseTime.Add(time.Hour),
		GeneratorURL: "http://prometheus.example.org/graph?g0=" + fingerprint,
		Fingerprint:  fingerprint,
		Status:       alertmanager.Status{State: "active"},
	}
	for _, opt := range opts {
		opt(&a)
	}
	return a
}

// newTestTracker builds a tracker with a fixed clock and fails the test on
// invalid options.
func newTestTracker(t testing.TB, mode string, resolveAfter int) *Tracker {
	t.Helper()
	tr, err := NewTracker(Options{
		Mode:         mode,
		ResolveAfter: resolveAfter,
		Now:          func() time.Time { return baseTime },
	})
	if err != nil {
		t.Fatalf("NewTracker(mode=%s, resolveAfter=%d): %v", mode, resolveAfter, err)
	}
	return tr
}

// step is one poll of a sequence with the batch it must produce.
type step struct {
	desc  string
	poll  Poll
	want  []Event
	check func(t *testing.T, tr *Tracker) // optional assertions after the poll
}

// runSequence feeds the steps in order and compares every batch with the
// expectation; it returns the produced batches for extra cross-checks.
func runSequence(t *testing.T, tr *Tracker, steps []step) [][]Event {
	t.Helper()
	batches := make([][]Event, 0, len(steps))
	for i, s := range steps {
		got := tr.Apply(s.poll)
		if !reflect.DeepEqual(got, s.want) {
			t.Fatalf("step %d (%s): batch\n got %s\nwant %s", i+1, s.desc, formatEvents(got), formatEvents(s.want))
		}
		batches = append(batches, got)
		if s.check != nil {
			s.check(t, tr)
		}
	}
	return batches
}

// formatEvents renders events for failure messages.
func formatEvents(events []Event) string {
	if len(events) == 0 {
		return "<no events>"
	}
	parts := make([]string, 0, len(events))
	for _, e := range events {
		parts = append(parts, fmt.Sprintf("{%s %s at %s}", e.Status, e.Alert.Fingerprint, e.DetectedAt.Format(time.RFC3339)))
	}
	return "[" + strings.Join(parts, " ") + "]"
}

func TestNewTrackerValidation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		mode         string
		resolveAfter int
		wantErr      bool
	}{
		{"classic ok", ModeClassic, 1, false},
		{"fork ok", ModeFork, 2, false},
		{"empty mode", "", 2, true},
		{"unknown mode", "hybrid", 2, true},
		{"mode is case sensitive", "Classic", 2, true},
		{"resolve after zero", ModeClassic, 0, true},
		{"resolve after negative", ModeFork, -1, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tr, err := NewTracker(Options{Mode: tt.mode, ResolveAfter: tt.resolveAfter})
			if tt.wantErr {
				if err == nil {
					t.Fatalf("mode %q resolveAfter %d: expected an error, got tracker %+v", tt.mode, tt.resolveAfter, tr)
				}
				if tr != nil {
					t.Fatalf("mode %q resolveAfter %d: error must come with a nil tracker", tt.mode, tt.resolveAfter)
				}
				return
			}
			if err != nil {
				t.Fatalf("mode %q resolveAfter %d: unexpected error: %v", tt.mode, tt.resolveAfter, err)
			}
			if tr == nil {
				t.Fatal("valid options must return a tracker")
			}
		})
	}
}

func TestNewAlertEmitsOnceAndRepeatsAreSilent(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{ModeClassic, ModeFork} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			tr := newTestTracker(t, mode, 2)
			runSequence(t, tr, []step{
				{
					desc: "first sight fires",
					poll: Poll{Time: at(1), Alerts: []alertmanager.Alert{mkAlert("fp-1")}},
					want: []Event{{Status: StatusFiring, Alert: mkAlert("fp-1"), DetectedAt: at(1)}},
				},
				{
					desc: "identical repeat is silent",
					poll: Poll{Time: at(2), Alerts: []alertmanager.Alert{mkAlert("fp-1")}},
				},
				{
					desc: "a rewritten endsAt is not a change",
					poll: Poll{Time: at(3), Alerts: []alertmanager.Alert{mkAlert("fp-1", withEndsAt(at(99)))}},
				},
				{
					desc: "inhibition (state without a silence) is not a change",
					poll: Poll{Time: at(4), Alerts: []alertmanager.Alert{mkAlert("fp-1", withState("suppressed"))}},
				},
			})
			if firing, suppressed := tr.Counts(); firing != 1 || suppressed != 0 {
				t.Fatalf("Counts() = (%d, %d), want (1, 0)", firing, suppressed)
			}
			if tr.Len() != 1 {
				t.Fatalf("Len() = %d, want 1", tr.Len())
			}
			gotAlert, gotStatus, ok := tr.Lookup("fp-1")
			if !ok {
				t.Fatal("Lookup(fp-1) must find the tracked alert")
			}
			if gotStatus != StatusFiring {
				t.Fatalf("Lookup status = %q, want %q", gotStatus, StatusFiring)
			}
			want := mkAlert("fp-1", withState("suppressed"))
			if !reflect.DeepEqual(gotAlert, want) {
				t.Fatalf("Lookup alert\n got %+v\nwant %+v", gotAlert, want)
			}
		})
	}
}

func TestForkSilenceSuppressesAndClassicIgnores(t *testing.T) {
	t.Parallel()

	t.Run("fork", func(t *testing.T) {
		t.Parallel()
		tr := newTestTracker(t, ModeFork, 2)
		runSequence(t, tr, []step{
			{
				desc: "active",
				poll: Poll{Time: at(1), Alerts: []alertmanager.Alert{mkAlert("fp-1")}},
				want: []Event{{Status: StatusFiring, Alert: mkAlert("fp-1"), DetectedAt: at(1)}},
			},
			{
				desc: "silenced",
				poll: Poll{Time: at(2), Alerts: []alertmanager.Alert{mkAlert("fp-1", withSilence("sil-1"))}},
				want: []Event{{Status: StatusSuppressed, Alert: mkAlert("fp-1", withSilence("sil-1")), DetectedAt: at(2)}},
			},
			{
				desc: "still silenced",
				poll: Poll{Time: at(3), Alerts: []alertmanager.Alert{mkAlert("fp-1", withSilence("sil-1"))}},
			},
			{
				desc: "silence expired fires again",
				poll: Poll{Time: at(4), Alerts: []alertmanager.Alert{mkAlert("fp-1")}},
				want: []Event{{Status: StatusFiring, Alert: mkAlert("fp-1"), DetectedAt: at(4)}},
			},
		})
		if firing, suppressed := tr.Counts(); firing != 1 || suppressed != 0 {
			t.Fatalf("Counts() = (%d, %d), want (1, 0)", firing, suppressed)
		}
	})

	t.Run("classic", func(t *testing.T) {
		t.Parallel()
		tr := newTestTracker(t, ModeClassic, 2)
		runSequence(t, tr, []step{
			{
				desc: "active",
				poll: Poll{Time: at(1), Alerts: []alertmanager.Alert{mkAlert("fp-1")}},
				want: []Event{{Status: StatusFiring, Alert: mkAlert("fp-1"), DetectedAt: at(1)}},
			},
			{
				desc: "silenced is ignored in classic mode",
				poll: Poll{Time: at(2), Alerts: []alertmanager.Alert{mkAlert("fp-1", withSilence("sil-1"))}},
			},
			{
				desc: "still silenced",
				poll: Poll{Time: at(3), Alerts: []alertmanager.Alert{mkAlert("fp-1", withSilence("sil-1"))}},
			},
			{
				desc: "silence expired",
				poll: Poll{Time: at(4), Alerts: []alertmanager.Alert{mkAlert("fp-1")}},
			},
		})
		if firing, suppressed := tr.Counts(); firing != 1 || suppressed != 0 {
			t.Fatalf("Counts() = (%d, %d), want (1, 0): silences must never suppress in classic mode", firing, suppressed)
		}
		if _, status, _ := tr.Lookup("fp-1"); status != StatusFiring {
			t.Fatalf("classic status under silence = %q, want %q", status, StatusFiring)
		}
	})
}

func TestContentChangeEmitsOneEvent(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		changed func() alertmanager.Alert
	}{
		{
			name: "label",
			changed: func() alertmanager.Alert {
				return mkAlert("fp-1", withSilence("sil-1"), withLabel("severity", "critical"))
			},
		},
		{
			name: "annotation",
			changed: func() alertmanager.Alert {
				return mkAlert("fp-1", withSilence("sil-1"), withAnnotation("runbook_url", "http://example.org/runbook"))
			},
		},
		{
			name:    "startsAt",
			changed: func() alertmanager.Alert { return mkAlert("fp-1", withSilence("sil-1"), withStartsAt(at(-5))) },
		},
		{
			name: "generatorURL",
			changed: func() alertmanager.Alert {
				return mkAlert("fp-1", withSilence("sil-1"), withGeneratorURL("http://example.org/other"))
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tr := newTestTracker(t, ModeFork, 2)
			runSequence(t, tr, []step{
				{
					desc: "first sight, silenced",
					poll: Poll{Time: at(1), Alerts: []alertmanager.Alert{mkAlert("fp-1", withSilence("sil-1"))}},
					want: []Event{{Status: StatusSuppressed, Alert: mkAlert("fp-1", withSilence("sil-1")), DetectedAt: at(1)}},
				},
				{
					desc: "content change keeps the current status",
					poll: Poll{Time: at(2), Alerts: []alertmanager.Alert{tt.changed()}},
					want: []Event{{Status: StatusSuppressed, Alert: tt.changed(), DetectedAt: at(2)}},
				},
				{
					desc: "the changed content repeats silently",
					poll: Poll{Time: at(3), Alerts: []alertmanager.Alert{tt.changed()}},
				},
			})
		})
	}
}

func TestStatusAndContentChangeEmitSingleEvent(t *testing.T) {
	t.Parallel()
	tr := newTestTracker(t, ModeFork, 2)
	runSequence(t, tr, []step{
		{
			desc: "first sight",
			poll: Poll{Time: at(1), Alerts: []alertmanager.Alert{mkAlert("fp-1")}},
			want: []Event{{Status: StatusFiring, Alert: mkAlert("fp-1"), DetectedAt: at(1)}},
		},
		{
			desc: "silence and label change in one poll produce exactly one event",
			poll: Poll{Time: at(2), Alerts: []alertmanager.Alert{mkAlert("fp-1", withSilence("sil-1"), withLabel("severity", "critical"))}},
			want: []Event{{Status: StatusSuppressed, Alert: mkAlert("fp-1", withSilence("sil-1"), withLabel("severity", "critical")), DetectedAt: at(2)}},
		},
	})
}

func TestMissingCountdownResolves(t *testing.T) {
	t.Parallel()

	t.Run("resolve after two missing polls", func(t *testing.T) {
		t.Parallel()
		tr := newTestTracker(t, ModeFork, 2)
		runSequence(t, tr, []step{
			{
				desc: "first sight",
				poll: Poll{Time: at(1), Alerts: []alertmanager.Alert{mkAlert("fp-1")}},
				want: []Event{{Status: StatusFiring, Alert: mkAlert("fp-1"), DetectedAt: at(1)}},
			},
			{
				desc: "first miss only counts down",
				poll: Poll{Time: at(2)},
				check: func(t *testing.T, tr *Tracker) {
					if tr.Len() != 1 {
						t.Fatalf("Len() during countdown = %d, want 1", tr.Len())
					}
					alert, status, ok := tr.Lookup("fp-1")
					if !ok || status != StatusFiring || !reflect.DeepEqual(alert, mkAlert("fp-1")) {
						t.Fatalf("Lookup during countdown = (%+v, %q, %v)", alert, status, ok)
					}
				},
			},
			{
				desc: "second miss resolves with endsAt set to the poll time",
				poll: Poll{Time: at(3)},
				want: []Event{{Status: StatusResolved, Alert: mkAlert("fp-1", withEndsAt(at(3))), DetectedAt: at(3)}},
			},
		})
		if tr.Len() != 0 {
			t.Fatalf("Len() after resolve = %d, want 0", tr.Len())
		}
		if firing, suppressed := tr.Counts(); firing != 0 || suppressed != 0 {
			t.Fatalf("Counts() after resolve = (%d, %d), want (0, 0)", firing, suppressed)
		}
		if _, _, ok := tr.Lookup("fp-1"); ok {
			t.Fatal("a resolved alert must be forgotten")
		}
	})

	t.Run("resolved keeps the last seen status block", func(t *testing.T) {
		t.Parallel()
		tr := newTestTracker(t, ModeFork, 1)
		runSequence(t, tr, []step{
			{
				desc: "silenced alert",
				poll: Poll{Time: at(1), Alerts: []alertmanager.Alert{mkAlert("fp-1", withSilence("sil-1"), withEndsAt(at(90)))}},
				want: []Event{{Status: StatusSuppressed, Alert: mkAlert("fp-1", withSilence("sil-1"), withEndsAt(at(90))), DetectedAt: at(1)}},
			},
			{
				desc: "missing resolves and overwrites endsAt",
				poll: Poll{Time: at(2)},
				want: []Event{{Status: StatusResolved, Alert: mkAlert("fp-1", withSilence("sil-1"), withEndsAt(at(2))), DetectedAt: at(2)}},
			},
		})
	})

	t.Run("reappear after one miss is silent", func(t *testing.T) {
		t.Parallel()
		tr := newTestTracker(t, ModeFork, 2)
		runSequence(t, tr, []step{
			{
				desc: "first sight",
				poll: Poll{Time: at(1), Alerts: []alertmanager.Alert{mkAlert("fp-1")}},
				want: []Event{{Status: StatusFiring, Alert: mkAlert("fp-1"), DetectedAt: at(1)}},
			},
			{desc: "one miss", poll: Poll{Time: at(2)}},
			{desc: "back unchanged", poll: Poll{Time: at(3), Alerts: []alertmanager.Alert{mkAlert("fp-1")}}},
			{desc: "one miss again", poll: Poll{Time: at(4)}},
			{
				desc: "second miss resolves",
				poll: Poll{Time: at(5)},
				want: []Event{{Status: StatusResolved, Alert: mkAlert("fp-1", withEndsAt(at(5))), DetectedAt: at(5)}},
			},
		})
	})

	t.Run("reappear with changed content emits", func(t *testing.T) {
		t.Parallel()
		tr := newTestTracker(t, ModeFork, 2)
		runSequence(t, tr, []step{
			{
				desc: "first sight",
				poll: Poll{Time: at(1), Alerts: []alertmanager.Alert{mkAlert("fp-1")}},
				want: []Event{{Status: StatusFiring, Alert: mkAlert("fp-1"), DetectedAt: at(1)}},
			},
			{desc: "one miss", poll: Poll{Time: at(2)}},
			{
				desc: "back with new content",
				poll: Poll{Time: at(3), Alerts: []alertmanager.Alert{mkAlert("fp-1", withLabel("severity", "critical"))}},
				want: []Event{{Status: StatusFiring, Alert: mkAlert("fp-1", withLabel("severity", "critical")), DetectedAt: at(3)}},
			},
		})
	})

	t.Run("resolve after one missing poll", func(t *testing.T) {
		t.Parallel()
		tr := newTestTracker(t, ModeClassic, 1)
		runSequence(t, tr, []step{
			{
				desc: "first sight",
				poll: Poll{Time: at(1), Alerts: []alertmanager.Alert{mkAlert("fp-1")}},
				want: []Event{{Status: StatusFiring, Alert: mkAlert("fp-1"), DetectedAt: at(1)}},
			},
			{
				desc: "single miss resolves at once",
				poll: Poll{Time: at(2)},
				want: []Event{{Status: StatusResolved, Alert: mkAlert("fp-1", withEndsAt(at(2))), DetectedAt: at(2)}},
			},
		})
	})

	t.Run("reappear after resolve fires again", func(t *testing.T) {
		t.Parallel()
		tr := newTestTracker(t, ModeClassic, 1)
		runSequence(t, tr, []step{
			{
				desc: "first sight",
				poll: Poll{Time: at(1), Alerts: []alertmanager.Alert{mkAlert("fp-1")}},
				want: []Event{{Status: StatusFiring, Alert: mkAlert("fp-1"), DetectedAt: at(1)}},
			},
			{
				desc: "resolved",
				poll: Poll{Time: at(2)},
				want: []Event{{Status: StatusResolved, Alert: mkAlert("fp-1", withEndsAt(at(2))), DetectedAt: at(2)}},
			},
			{
				desc: "a resolved alert reappearing is a new alert",
				poll: Poll{Time: at(3), Alerts: []alertmanager.Alert{mkAlert("fp-1")}},
				want: []Event{{Status: StatusFiring, Alert: mkAlert("fp-1"), DetectedAt: at(3)}},
			},
		})
	})
}

func TestRefreshResendsPresentAlerts(t *testing.T) {
	t.Parallel()
	tr := newTestTracker(t, ModeFork, 2)
	runSequence(t, tr, []step{
		{
			desc: "refresh on first sight emits one event per alert",
			poll: Poll{Time: at(1), Refresh: true, Alerts: []alertmanager.Alert{mkAlert("fp-a"), mkAlert("fp-b")}},
			want: []Event{
				{Status: StatusFiring, Alert: mkAlert("fp-a"), DetectedAt: at(1)},
				{Status: StatusFiring, Alert: mkAlert("fp-b"), DetectedAt: at(1)},
			},
		},
		{
			desc: "refresh re-sends everything unchanged",
			poll: Poll{Time: at(2), Refresh: true, Alerts: []alertmanager.Alert{mkAlert("fp-a"), mkAlert("fp-b")}},
			want: []Event{
				{Status: StatusFiring, Alert: mkAlert("fp-a"), DetectedAt: at(2)},
				{Status: StatusFiring, Alert: mkAlert("fp-b"), DetectedAt: at(2)},
			},
		},
		{
			desc: "a transition is not duplicated by the refresh",
			poll: Poll{Time: at(3), Refresh: true, Alerts: []alertmanager.Alert{mkAlert("fp-a"), mkAlert("fp-b", withSilence("sil-1"))}},
			want: []Event{
				{Status: StatusFiring, Alert: mkAlert("fp-a"), DetectedAt: at(3)},
				{Status: StatusSuppressed, Alert: mkAlert("fp-b", withSilence("sil-1")), DetectedAt: at(3)},
			},
		},
		{
			desc: "an alert in the countdown is not re-sent",
			poll: Poll{Time: at(4), Refresh: true, Alerts: []alertmanager.Alert{mkAlert("fp-a")}},
			want: []Event{
				{Status: StatusFiring, Alert: mkAlert("fp-a"), DetectedAt: at(4)},
			},
			check: func(t *testing.T, tr *Tracker) {
				if tr.Len() != 2 {
					t.Fatalf("Len() = %d, want 2: the countdown alert is still tracked", tr.Len())
				}
			},
		},
		{
			desc: "no refresh, no re-send",
			poll: Poll{Time: at(5), Alerts: []alertmanager.Alert{mkAlert("fp-a"), mkAlert("fp-b", withSilence("sil-1"))}},
		},
		{
			desc: "refresh with an empty poll sends nothing",
			poll: Poll{Time: at(6), Refresh: true},
		},
		{
			desc: "resolution still happens during a refresh poll, sorted by key",
			poll: Poll{Time: at(7), Refresh: true},
			want: []Event{
				{Status: StatusResolved, Alert: mkAlert("fp-a", withEndsAt(at(7))), DetectedAt: at(7)},
				{Status: StatusResolved, Alert: mkAlert("fp-b", withSilence("sil-1"), withEndsAt(at(7))), DetectedAt: at(7)},
			},
		},
	})
}

func TestBatchOrderIsDeterministic(t *testing.T) {
	t.Parallel()
	// resolveAfter 1: every alert absent from the second poll resolves at
	// once. The resolved events come from a map iteration, so without
	// sorting by key the batch order would differ between runs.
	sequence := func() []step {
		return []step{
			{
				desc: "seed five alerts in mixed order",
				poll: Poll{Time: at(1), Alerts: []alertmanager.Alert{
					mkAlert("fp-3"), mkAlert("fp-1"), mkAlert("fp-5"), mkAlert("fp-2"), mkAlert("fp-4"),
				}},
				want: []Event{
					{Status: StatusFiring, Alert: mkAlert("fp-3"), DetectedAt: at(1)},
					{Status: StatusFiring, Alert: mkAlert("fp-1"), DetectedAt: at(1)},
					{Status: StatusFiring, Alert: mkAlert("fp-5"), DetectedAt: at(1)},
					{Status: StatusFiring, Alert: mkAlert("fp-2"), DetectedAt: at(1)},
					{Status: StatusFiring, Alert: mkAlert("fp-4"), DetectedAt: at(1)},
				},
			},
			{
				desc: "present events in poll order, then resolved by key",
				poll: Poll{Time: at(2), Alerts: []alertmanager.Alert{mkAlert("fp-2", withLabel("severity", "critical"))}},
				want: []Event{
					{Status: StatusFiring, Alert: mkAlert("fp-2", withLabel("severity", "critical")), DetectedAt: at(2)},
					{Status: StatusResolved, Alert: mkAlert("fp-1", withEndsAt(at(2))), DetectedAt: at(2)},
					{Status: StatusResolved, Alert: mkAlert("fp-3", withEndsAt(at(2))), DetectedAt: at(2)},
					{Status: StatusResolved, Alert: mkAlert("fp-4", withEndsAt(at(2))), DetectedAt: at(2)},
					{Status: StatusResolved, Alert: mkAlert("fp-5", withEndsAt(at(2))), DetectedAt: at(2)},
				},
			},
		}
	}

	first := runSequence(t, newTestTracker(t, ModeFork, 1), sequence())
	second := runSequence(t, newTestTracker(t, ModeFork, 1), sequence())
	for i := range first {
		if !reflect.DeepEqual(first[i], second[i]) {
			t.Fatalf("batch %d differs between runs:\n got %s\nwant %s", i+1, formatEvents(first[i]), formatEvents(second[i]))
		}
	}
}

func TestStateAccessorsAndReset(t *testing.T) {
	t.Parallel()
	tr := newTestTracker(t, ModeFork, 2)

	if firing, suppressed := tr.Counts(); firing != 0 || suppressed != 0 {
		t.Fatalf("fresh Counts() = (%d, %d), want (0, 0)", firing, suppressed)
	}
	if tr.Len() != 0 {
		t.Fatalf("fresh Len() = %d, want 0", tr.Len())
	}
	if _, _, ok := tr.Lookup("fp-1"); ok {
		t.Fatal("fresh Lookup must miss")
	}

	if got := tr.Apply(Poll{Time: at(1), Alerts: []alertmanager.Alert{mkAlert("fp-1"), mkAlert("fp-2", withSilence("sil-1"))}}); len(got) != 2 {
		t.Fatalf("first poll emitted %d events, want 2: %s", len(got), formatEvents(got))
	}
	if firing, suppressed := tr.Counts(); firing != 1 || suppressed != 1 {
		t.Fatalf("Counts() = (%d, %d), want (1, 1)", firing, suppressed)
	}
	if tr.Len() != 2 {
		t.Fatalf("Len() = %d, want 2", tr.Len())
	}
	alert, status, ok := tr.Lookup("fp-2")
	if !ok || status != StatusSuppressed || !reflect.DeepEqual(alert, mkAlert("fp-2", withSilence("sil-1"))) {
		t.Fatalf("Lookup(fp-2) = (%+v, %q, %v)", alert, status, ok)
	}

	// fp-1 goes into the countdown: Len keeps it, Counts drops it.
	if got := tr.Apply(Poll{Time: at(2), Alerts: []alertmanager.Alert{mkAlert("fp-2", withSilence("sil-1"))}}); got != nil {
		t.Fatalf("countdown poll emitted %s", formatEvents(got))
	}
	if tr.Len() != 2 {
		t.Fatalf("Len() during countdown = %d, want 2", tr.Len())
	}
	if firing, suppressed := tr.Counts(); firing != 0 || suppressed != 1 {
		t.Fatalf("Counts() during countdown = (%d, %d), want (0, 1)", firing, suppressed)
	}
	if _, status, ok := tr.Lookup("fp-1"); !ok || status != StatusFiring {
		t.Fatalf("Lookup during countdown = (%q, %v), want (%q, true)", status, ok, StatusFiring)
	}

	// Reset drops everything without events and leaves a working tracker.
	tr.Reset()
	if tr.Len() != 0 {
		t.Fatalf("Len() after reset = %d, want 0", tr.Len())
	}
	if firing, suppressed := tr.Counts(); firing != 0 || suppressed != 0 {
		t.Fatalf("Counts() after reset = (%d, %d), want (0, 0)", firing, suppressed)
	}
	if _, _, ok := tr.Lookup("fp-2"); ok {
		t.Fatal("Lookup after reset must miss")
	}
	if got := tr.Apply(Poll{Time: at(3), Alerts: []alertmanager.Alert{mkAlert("fp-3")}}); len(got) != 1 || got[0].Status != StatusFiring {
		t.Fatalf("poll after reset emitted %s, want one firing event", formatEvents(got))
	}
}

func TestZeroPollTimeFallsBackToClock(t *testing.T) {
	t.Parallel()
	clock := at(100)
	tr, err := NewTracker(Options{Mode: ModeFork, ResolveAfter: 1, Now: func() time.Time { return clock }})
	if err != nil {
		t.Fatalf("NewTracker: %v", err)
	}
	got := tr.Apply(Poll{Alerts: []alertmanager.Alert{mkAlert("fp-1")}})
	if len(got) != 1 || !got[0].DetectedAt.Equal(clock) {
		t.Fatalf("zero poll time: emitted %s, want one event detected at %s", formatEvents(got), clock)
	}
	got = tr.Apply(Poll{})
	if len(got) != 1 || got[0].Status != StatusResolved || !got[0].Alert.EndsAt.Equal(clock) {
		t.Fatalf("zero poll time resolution: emitted %s, want one resolved event at %s", formatEvents(got), clock)
	}
}

func TestNilClockUsesTimeNow(t *testing.T) {
	t.Parallel()
	tr, err := NewTracker(Options{Mode: ModeClassic, ResolveAfter: 2})
	if err != nil {
		t.Fatalf("NewTracker: %v", err)
	}
	before := time.Now()
	got := tr.Apply(Poll{Alerts: []alertmanager.Alert{mkAlert("fp-1")}})
	after := time.Now()
	if len(got) != 1 {
		t.Fatalf("emitted %d events, want 1", len(got))
	}
	if got[0].DetectedAt.Before(before) || got[0].DetectedAt.After(after) {
		t.Fatalf("DetectedAt %s is outside [%s, %s]", got[0].DetectedAt, before, after)
	}
}

func TestDuplicateKeysInOnePoll(t *testing.T) {
	t.Parallel()
	tr := newTestTracker(t, ModeFork, 2)
	runSequence(t, tr, []step{
		{
			desc: "the same alert twice emits once",
			poll: Poll{Time: at(1), Alerts: []alertmanager.Alert{mkAlert("fp-1"), mkAlert("fp-1")}},
			want: []Event{{Status: StatusFiring, Alert: mkAlert("fp-1"), DetectedAt: at(1)}},
		},
		{
			desc: "the same alert twice with refresh still emits once",
			poll: Poll{Time: at(2), Refresh: true, Alerts: []alertmanager.Alert{mkAlert("fp-1"), mkAlert("fp-1")}},
			want: []Event{{Status: StatusFiring, Alert: mkAlert("fp-1"), DetectedAt: at(2)}},
		},
	})
	if tr.Len() != 1 {
		t.Fatalf("Len() = %d, want 1", tr.Len())
	}
}

// splitmix64 is a tiny deterministic PRNG for the property test. A fixed
// seed keeps the sequence reproducible; crypto quality is irrelevant here
// and math/rand would trip the gosec weak-random check in lint.
type splitmix64 struct{ state uint64 }

func (s *splitmix64) next() uint64 {
	s.state += 0x9e3779b97f4a7c15
	z := s.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// float64 returns a uniform value in [0, 1).
func (s *splitmix64) float64() float64 {
	return float64(s.next()>>11) / (1 << 53)
}

func TestApplyRandomizedInvariants(t *testing.T) {
	t.Parallel()
	const (
		alertCount   = 24
		pollCount    = 3000
		resolveAfter = 2
	)
	rng := &splitmix64{state: 42}
	tr := newTestTracker(t, ModeFork, resolveAfter)
	misses := make(map[string]int)

	for p := 0; p < pollCount; p++ {
		now := at(p + 1)
		alerts := make([]alertmanager.Alert, 0, alertCount)
		present := make(map[string]alertmanager.Alert, alertCount)
		for i := 0; i < alertCount; i++ {
			key := fmt.Sprintf("fp-%02d", i)
			if rng.float64() >= 0.85 {
				continue // absent from this poll
			}
			var opts []alertOption
			if rng.float64() < 0.15 {
				opts = append(opts, withSilence("sil-fixed"))
			}
			if rng.float64() < 0.05 {
				opts = append(opts, withLabel("flip", fmt.Sprint(rng.next()%3)))
			}
			alert := mkAlert(key, opts...)
			alerts = append(alerts, alert)
			present[key] = alert
		}

		batch := tr.Apply(Poll{Time: now, Alerts: alerts, Refresh: p%7 == 0})

		// Keys are unique inside a batch, statuses are known, times match.
		batchKeys := make(map[string]bool, len(batch))
		for _, ev := range batch {
			key := ev.Alert.Key()
			if batchKeys[key] {
				t.Fatalf("poll %d: duplicate key %s inside one batch", p, key)
			}
			batchKeys[key] = true
			switch ev.Status {
			case StatusFiring, StatusSuppressed, StatusResolved:
			default:
				t.Fatalf("poll %d: invalid event status %q", p, ev.Status)
			}
			if !ev.DetectedAt.Equal(now) {
				t.Fatalf("poll %d: DetectedAt %s, want %s", p, ev.DetectedAt, now)
			}
		}

		// An alert present in the latest poll is never resolved, and a
		// resolved event carries the absence time in endsAt.
		for _, ev := range batch {
			if ev.Status != StatusResolved {
				continue
			}
			if _, stillPresent := present[ev.Alert.Key()]; stillPresent {
				t.Fatalf("poll %d: present alert %s reported resolved", p, ev.Alert.Key())
			}
			if !ev.Alert.EndsAt.Equal(now) {
				t.Fatalf("poll %d: resolved endsAt %s, want %s", p, ev.Alert.EndsAt, now)
			}
		}

		// Present alerts are tracked as present with the classified status.
		for key, alert := range present {
			e, ok := tr.entries[key]
			if !ok {
				t.Fatalf("poll %d: present alert %s is not tracked", p, key)
			}
			if e.missing != 0 {
				t.Fatalf("poll %d: present alert %s has missing count %d", p, key, e.missing)
			}
			if want := tr.classify(alert); e.status != want {
				t.Fatalf("poll %d: alert %s has status %q, want %q", p, key, e.status, want)
			}
			misses[key] = 0
		}

		// After resolve_after consecutive misses the alert is gone.
		for key := range misses {
			if _, isPresent := present[key]; !isPresent {
				misses[key]++
			}
			if misses[key] >= resolveAfter {
				if _, _, ok := tr.Lookup(key); ok {
					t.Fatalf("poll %d: alert %s still tracked after %d consecutive misses", p, key, misses[key])
				}
			}
		}

		// Counts matches the direct scan, and Counts plus the countdown
		// entries always equals Len.
		directFiring, directSuppressed, countdown := 0, 0, 0
		for _, e := range tr.entries {
			if e.missing > 0 {
				countdown++
				continue
			}
			switch e.status {
			case StatusFiring:
				directFiring++
			case StatusSuppressed:
				directSuppressed++
			}
		}
		firing, suppressed := tr.Counts()
		if firing != directFiring || suppressed != directSuppressed {
			t.Fatalf("poll %d: Counts() = (%d, %d), direct scan gives (%d, %d)", p, firing, suppressed, directFiring, directSuppressed)
		}
		if firing+suppressed+countdown != tr.Len() {
			t.Fatalf("poll %d: Counts (%d, %d) + countdown %d != Len %d", p, firing, suppressed, countdown, tr.Len())
		}
	}
}

// BenchmarkApply5000 measures a no-change poll over 5000 stable alerts, the
// upper end of the operating budget (5000 alerts per target every 30 s).
// Benchmarks are not part of make test; run with:
//
//	go test -bench BenchmarkApply5000 -benchmem -run '^$' ./internal/state
func BenchmarkApply5000(b *testing.B) {
	alerts := make([]alertmanager.Alert, 0, 5000)
	for i := 0; i < 5000; i++ {
		alerts = append(alerts, mkAlert(fmt.Sprintf("fp-%04d", i)))
	}
	tr, err := NewTracker(Options{Mode: ModeFork, ResolveAfter: 2})
	if err != nil {
		b.Fatalf("NewTracker: %v", err)
	}
	tr.Apply(Poll{Time: baseTime, Alerts: alerts})
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tr.Apply(Poll{Time: baseTime, Alerts: alerts})
	}
}

// TestTrackedFingerprints pins the set the reconciliation compares against
// Keep: present entries AND countdown entries, empty fingerprints skipped,
// and a fresh copy returned on every call.
func TestTrackedFingerprints(t *testing.T) {
	t.Parallel()
	tr := newTestTracker(t, ModeClassic, 2)

	if got := tr.TrackedFingerprints(); len(got) != 0 {
		t.Fatalf("fresh TrackedFingerprints = %v, want empty", got)
	}

	// Poll 1: two fingerprinted alerts and one raw alert with an empty
	// fingerprint.
	if got := tr.Apply(Poll{Time: at(1), Alerts: []alertmanager.Alert{mkAlert("fp-1"), mkAlert("fp-2"), mkAlert("")}}); len(got) != 3 {
		t.Fatalf("first poll emitted %s, want 3 events", formatEvents(got))
	}
	want := map[string]struct{}{"fp-1": {}, "fp-2": {}}
	got := tr.TrackedFingerprints()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("TrackedFingerprints = %v, want %v (the empty fingerprint must be skipped)", got, want)
	}

	// The result is a copy: mutating it never changes the tracker.
	got["fp-1"] = struct{}{}
	delete(got, "fp-2")
	if again := tr.TrackedFingerprints(); !reflect.DeepEqual(again, want) {
		t.Fatalf("TrackedFingerprints after a caller mutation = %v, want the untouched %v", again, want)
	}

	// Poll 2: both fingerprinted alerts go into the missing countdown; the
	// raw alert (empty fingerprint, resolve_after 2 not reached) stays
	// tracked too. The reconciliation set must keep the countdown entries:
	// an alert that merely missed one poll must not be resolved by the
	// reconciliation before resolve_after had its say.
	if got := tr.Apply(Poll{Time: at(2)}); got != nil {
		t.Fatalf("countdown poll emitted %s", formatEvents(got))
	}
	if tr.Len() != 3 {
		t.Fatalf("Len() during countdown = %d, want 3", tr.Len())
	}
	if again := tr.TrackedFingerprints(); !reflect.DeepEqual(again, want) {
		t.Fatalf("TrackedFingerprints during countdown = %v, want %v (countdown entries count)", again, want)
	}

	// Poll 3: everything resolves and the set empties.
	if got := tr.Apply(Poll{Time: at(3)}); len(got) != 3 {
		t.Fatalf("resolving poll emitted %s, want 3 events", formatEvents(got))
	}
	if got := tr.TrackedFingerprints(); len(got) != 0 {
		t.Fatalf("TrackedFingerprints after resolution = %v, want empty", got)
	}
}
