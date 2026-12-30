// Tests for the reconciliation hook of the poller (FR-R1): the step runs
// inline after the events of a successful poll, on the target goroutine,
// never after a fully failed poll, and its batches reach the same Events
// callback in order.
package poller

import (
	"context"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/state"
)

// recGoroutineID returns the id of the calling goroutine, parsed from the
// first line of its stack ("goroutine N [running]:"). The reconciliation
// contract requires the step to run on the same goroutine as the Events
// callback of the same poll.
func recGoroutineID() string {
	buf := make([]byte, 64)
	n := runtime.Stack(buf, false)
	fields := strings.Fields(string(buf[:n]))
	if len(fields) < 2 {
		return ""
	}
	return fields[1]
}

// recEvent is one batch delivered to the Events callback, with the
// goroutine it was delivered on.
type recEvent struct {
	target string
	events []state.Event
	gid    string
}

// recRecorder collects the poll event batches and the reconciliation calls.
type recRecorder struct {
	mu          sync.Mutex
	batches     []recEvent
	calls       int
	tracked     []map[string]struct{}
	gids        []string
	emitBatches [][]state.Event
}

func (r *recRecorder) onEvents(target string, batch []state.Event) {
	events := make([]state.Event, len(batch))
	copy(events, batch)
	r.mu.Lock()
	r.batches = append(r.batches, recEvent{target: target, events: events, gid: recGoroutineID()})
	r.mu.Unlock()
}

// onReconcile is the Options.Reconcile hook: it records the tracked set and
// replays the emit batches the test installed.
func (r *recRecorder) onReconcile(ctx context.Context, target string, tracked func() map[string]struct{}, emit func([]state.Event)) {
	trackedSet := tracked()
	for _, batch := range r.takeEmitBatches() {
		emit(batch)
	}
	gid := recGoroutineID()
	r.mu.Lock()
	r.calls++
	r.tracked = append(r.tracked, trackedSet)
	r.gids = append(r.gids, gid)
	r.mu.Unlock()
}

// queueEmitBatches installs the batches the next reconciliation call emits.
func (r *recRecorder) queueEmitBatches(batches ...[]state.Event) {
	r.mu.Lock()
	r.emitBatches = append(r.emitBatches, batches...)
	r.mu.Unlock()
}

func (r *recRecorder) takeEmitBatches() [][]state.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.emitBatches
	r.emitBatches = nil
	return out
}

func (r *recRecorder) snapshot() (batches []recEvent, calls int, tracked []map[string]struct{}, gids []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]recEvent(nil), r.batches...), r.calls, append([]map[string]struct{}(nil), r.tracked...), append([]string(nil), r.gids...)
}

// waitCalls waits until at least n reconciliation calls happened.
func (r *recRecorder) waitCalls(t *testing.T, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, calls, _, _ := r.snapshot(); calls >= n {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	_, calls, _, _ := r.snapshot()
	t.Fatalf("only %d reconciliation calls within 5s, want at least %d", calls, n)
}

// waitBatches2 waits until at least n event batches arrived and returns all
// of them.
func (r *recRecorder) waitBatches2(t *testing.T, n int) []recEvent {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		batches, _, _, _ := r.snapshot()
		if len(batches) >= n {
			return batches
		}
		time.Sleep(5 * time.Millisecond)
	}
	batches, _, _, _ := r.snapshot()
	t.Fatalf("only %d event batches within 5s, want at least %d", len(batches), n)
	return nil
}

// TestReconcileHookOrderAndGoroutine pins the ordering contract: on the first
// successful poll the firing event batch of the poll reaches Events first,
// then the batch the reconciliation emits; both run on the target goroutine.
func TestReconcileHookOrderAndGoroutine(t *testing.T) {
	stub := newStubAM(t)
	stub.setScript(
		scriptStep{alerts: []alertmanager.Alert{mkAlert("fp-1")}}, // poll 1: the alert appears
	)
	rec := &recRecorder{}
	rec.queueEmitBatches([]state.Event{{
		Status:     state.StatusResolved,
		DetectedAt: baseTime,
		Alert:      mkAlert("fp-orphan-1"),
	}})
	target := testTarget("billing", time.Minute, stub.url())
	p, err := New(Options{
		Config:    testConfig(state.ModeClassic, 2, target),
		Events:    rec.onEvents,
		Reconcile: rec.onReconcile,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	batches := rec.waitBatches2(t, 2)
	if batches[0].target != "billing" || len(batches[0].events) != 1 ||
		batches[0].events[0].Status != state.StatusFiring || batches[0].events[0].Alert.Key() != "fp-1" {
		t.Fatalf("first batch = %+v, want the firing event of fp-1", batches[0])
	}
	if batches[1].target != "billing" || len(batches[1].events) != 1 ||
		batches[1].events[0].Status != state.StatusResolved || batches[1].events[0].Alert.Key() != "fp-orphan-1" {
		t.Fatalf("second batch = %+v, want the reconciliation resolved event of fp-orphan-1", batches[1])
	}

	rec.waitCalls(t, 1)
	_, _, _, gids := rec.snapshot()
	if gids[0] == "" || gids[0] != batches[0].gid {
		t.Fatalf("reconciliation goroutine %q, events callback goroutine %q, want them equal", gids[0], batches[0].gid)
	}

	// No more polls happen (a minute interval), so nothing extra arrived.
	stop()
	if b, _, _, _ := rec.snapshot(); len(b) != 2 {
		t.Fatalf("batches after stop = %d, want 2", len(b))
	}
}

// TestReconcileHookNotCalledAfterFailedPoll checks that a fully failed poll
// does not run the step: the reconciliation must only follow successful
// polls.
func TestReconcileHookNotCalledAfterFailedPoll(t *testing.T) {
	stub := newStubAM(t)
	stub.setScript(
		scriptStep{alerts: []alertmanager.Alert{mkAlert("fp-1")}}, // poll 1: success
		scriptStep{code: 500}, // poll 2: every URL down
		scriptStep{code: 500}, // poll 3 and on: still down
	)
	rec := &recRecorder{}
	target := testTarget("billing", 15*time.Millisecond, stub.url())
	p, err := New(Options{
		Config:    testConfig(state.ModeClassic, 2, target),
		Events:    rec.onEvents,
		Reconcile: rec.onReconcile,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	rec.waitCalls(t, 1)
	waitStatus(t, p, "billing", func(s Status) bool { return s.ConsecutiveFailures >= 2 })

	_, calls, _, _ := rec.snapshot()
	if calls != 1 {
		t.Fatalf("reconciliation calls = %d, want 1 (the failed polls must not run the step)", calls)
	}
}

// TestReconcileHookTrackedSet checks that the tracked set handed to the step
// mirrors the tracker state of that poll: present and countdown entries are
// included, resolved entries are gone.
func TestReconcileHookTrackedSet(t *testing.T) {
	stub := newStubAM(t)
	stub.setScript(
		scriptStep{alerts: []alertmanager.Alert{mkAlert("fp-1"), mkAlert("fp-2")}}, // poll 1: both appear
		scriptStep{alerts: []alertmanager.Alert{mkAlert("fp-1"), mkAlert("fp-2")}}, // poll 2: unchanged
		scriptStep{alerts: []alertmanager.Alert{mkAlert("fp-1")}},                  // poll 3: fp-2 in countdown
		scriptStep{alerts: []alertmanager.Alert{mkAlert("fp-1")}},                  // poll 4: fp-2 resolved
	)
	rec := &recRecorder{}
	target := testTarget("billing", 15*time.Millisecond, stub.url())
	p, err := New(Options{
		Config:    testConfig(state.ModeClassic, 2, target),
		Events:    rec.onEvents,
		Reconcile: rec.onReconcile,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	rec.waitCalls(t, 4)
	_, _, tracked, _ := rec.snapshot()

	if len(tracked[0]) != 2 {
		t.Fatalf("tracked after poll 1 = %v, want {fp-1, fp-2}", tracked[0])
	}
	if _, ok := tracked[0]["fp-1"]; !ok {
		t.Fatalf("tracked after poll 1 = %v, want fp-1 tracked", tracked[0])
	}
	if _, ok := tracked[0]["fp-2"]; !ok {
		t.Fatalf("tracked after poll 1 = %v, want fp-2 tracked", tracked[0])
	}
	if _, ok := tracked[1]["fp-1"]; !ok {
		t.Fatalf("tracked after poll 2 = %v, want fp-1 still tracked", tracked[1])
	}
	// Poll 3: fp-2 missed one poll and sits in the countdown; the tracked set
	// must still contain it so the reconciliation cannot resolve it before
	// resolve_after had its say.
	if _, ok := tracked[2]["fp-2"]; !ok {
		t.Fatalf("tracked after poll 3 = %v, want the countdown entry fp-2 included", tracked[2])
	}
	// Poll 4: fp-2 is resolved and must have left the set.
	if _, ok := tracked[3]["fp-2"]; ok {
		t.Fatalf("tracked after poll 4 = %v, want fp-2 gone after its resolution", tracked[3])
	}
	if _, ok := tracked[3]["fp-1"]; !ok {
		t.Fatalf("tracked after poll 4 = %v, want fp-1 still tracked", tracked[3])
	}
}

// TestReconcileHookWithoutEventsCallback checks that emit with a nil Events
// callback is a harmless no-op: the step must not panic and the next poll
// proceeds normally.
func TestReconcileHookWithoutEventsCallback(t *testing.T) {
	stub := newStubAM(t)
	stub.setScript(
		scriptStep{alerts: []alertmanager.Alert{mkAlert("fp-1")}},
		scriptStep{alerts: []alertmanager.Alert{mkAlert("fp-1")}},
	)
	rec := &recRecorder{}
	rec.queueEmitBatches([]state.Event{{
		Status:     state.StatusResolved,
		DetectedAt: baseTime,
		Alert:      mkAlert("fp-orphan-1"),
	}})
	target := testTarget("billing", 15*time.Millisecond, stub.url())
	p, err := New(Options{
		Config:    testConfig(state.ModeClassic, 2, target),
		Reconcile: rec.onReconcile,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	rec.waitCalls(t, 2)
	waitStatus(t, p, "billing", func(s Status) bool { return s.Firing == 1 })
}
