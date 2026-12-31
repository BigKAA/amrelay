// Tests for the merged snapshot: the configuration order of the targets,
// the field mapping of every source, the null-free reconcile object, the
// worst-state Keep aggregation and the before-Attach shape.
package status

import (
	"fmt"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/coordination"
	"github.com/BigKAA/amrelay/internal/dispatcher"
	"github.com/BigKAA/amrelay/internal/poller"
	"github.com/BigKAA/amrelay/internal/reconcile"
)

// fakePoller is a poller source with canned statuses. Real sources return
// their statuses sorted by name; the fakes do the same, so the test proves
// the collector re-orders by CONFIGURATION order, not by the source order.
type fakePoller struct{ statuses []poller.Status }

func (f fakePoller) Statuses() []poller.Status { return f.statuses }

type fakeDispatcher struct{ statuses []dispatcher.Status }

func (f fakeDispatcher) Statuses() []dispatcher.Status { return f.statuses }

type fakeReconciler struct{ statuses []reconcile.Status }

func (f fakeReconciler) Statuses() []reconcile.Status { return f.statuses }

var (
	testStart = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	testBuild = Build{Version: "1.2.3", Commit: "abc1234", BuildDate: "2026-01-01T00:00:00Z", GoVersion: "go1.25.0"}
)

func TestSnapshotBeforeAttach(t *testing.T) {
	c := New(testStart, testBuild)
	sn := c.Snapshot()

	if sn.Targets == nil {
		t.Error("targets slice is nil, want an empty non-nil slice")
	}
	if len(sn.Targets) != 0 {
		t.Errorf("targets = %d entries, want 0 before Attach", len(sn.Targets))
	}
	if sn.Runtime.Keep.State != KeepStateUnknown {
		t.Errorf("keep state = %q, want %q before any send", sn.Runtime.Keep.State, KeepStateUnknown)
	}
	if sn.Runtime.Mode != "" {
		t.Errorf("mode = %q, want empty before Attach", sn.Runtime.Mode)
	}
	if sn.Runtime.StartTime != testStart.Format(time.RFC3339) {
		t.Errorf("startTime = %q, want the construction time", sn.Runtime.StartTime)
	}
	if sn.Build != testBuild {
		t.Errorf("build = %+v, want the construction build fields", sn.Build)
	}
	if sn.CollectedAt.IsZero() {
		t.Error("collectedAt is zero, want the snapshot time")
	}
	if !c.StartedAt().Equal(testStart) {
		t.Errorf("StartedAt = %v, want the construction time", c.StartedAt())
	}
}

// TestSnapshotMergesSourcesInConfigurationOrder pins the merged shape and
// the order: the configuration lists zulu before alpha while every source
// reports alpha first (sorted by name like the real components), and the
// snapshot must follow the configuration.
func TestSnapshotMergesSourcesInConfigurationOrder(t *testing.T) {
	pollAt := time.Date(2026, 2, 1, 10, 0, 0, 0, time.UTC)
	sendAt := time.Date(2026, 2, 1, 10, 0, 5, 0, time.UTC)
	attemptAt := time.Date(2026, 2, 1, 10, 0, 6, 0, time.UTC)

	c := New(testStart, testBuild)
	c.Attach(Sources{
		Targets: []string{"zulu", "alpha"},
		Poller: fakePoller{statuses: []poller.Status{
			{
				Target: "alpha", Owned: true, Up: true, LastPoll: pollAt,
				LastDuration: 1500 * time.Millisecond, Firing: 3, Suppressed: 1,
				URLs: []poller.URLStatus{
					{URL: "http://alpha-a:9093", State: poller.URLUp},
					{URL: "http://alpha-b:9093", State: poller.URLDown, Error: "connection refused"},
				},
			},
			{
				Target: "zulu", Owned: false, Up: false,
				LastError: "all URLs failed", ConsecutiveFailures: 2,
				URLs: []poller.URLStatus{{URL: "http://zulu-a:9093", State: poller.URLUnknown}},
			},
		}},
		Dispatcher: fakeDispatcher{statuses: []dispatcher.Status{
			{Target: "alpha", Sent: 12, Failed: 1, Dropped: 2, QueueDepth: 3, LastSend: sendAt, LastError: ""},
			{Target: "zulu", Sent: 0, Failed: 0, Dropped: 0, QueueDepth: 0, LastError: "target \"zulu\": keep refused"},
		}},
		Reconciler: fakeReconciler{statuses: []reconcile.Status{
			{
				Target: "alpha", Enabled: true, LastAttempt: attemptAt,
				Result: reconcile.ResultOK, KeepAlerts: 4, Matched: 3, Resolved: 1,
			},
			{Target: "zulu", Enabled: false, DisabledReason: reconcile.DisabledReasonNoProvider},
		}},
		KeepURL: "https://keep.example.com",
		Mode:    "classic",
		Coordination: func() (coordination.Info, bool) {
			return coordination.Info{Type: "static", Identity: "replica-1"}, true
		},
	})

	sn := c.Snapshot()

	if sn.Runtime.Mode != "classic" {
		t.Errorf("mode = %q, want classic", sn.Runtime.Mode)
	}
	if sn.Runtime.Keep.URL != "https://keep.example.com" {
		t.Errorf("keep url = %q, want the source url", sn.Runtime.Keep.URL)
	}
	coord := sn.Runtime.Coordination
	if coord.Type != "static" || coord.Identity != "replica-1" || coord.Namespace != "" || !coord.Ready {
		t.Errorf("coordination = %+v, want static/replica-1/ready", coord)
	}

	// Configuration order, not the sorted order the sources report.
	if len(sn.Targets) != 2 || sn.Targets[0].Name != "zulu" || sn.Targets[1].Name != "alpha" {
		t.Fatalf("target order = [%s, %s], want [zulu alpha] in configuration order",
			sn.Targets[0].Name, sn.Targets[1].Name)
	}

	zulu := sn.Targets[0]
	if zulu.Owned || zulu.Up {
		t.Errorf("zulu owned/up = %v/%v, want false/false", zulu.Owned, zulu.Up)
	}
	if zulu.LastError != "all URLs failed" || zulu.ConsecutiveFailures != 2 {
		t.Errorf("zulu error/failures = %q/%d, want the poller values", zulu.LastError, zulu.ConsecutiveFailures)
	}
	if zulu.LastPoll != nil {
		t.Errorf("zulu lastPoll = %v, want null before the first poll", *zulu.LastPoll)
	}
	if zulu.LastSendError != "target \"zulu\": keep refused" {
		t.Errorf("zulu lastSendError = %q, want the dispatcher error", zulu.LastSendError)
	}
	if zulu.Reconcile.Enabled || zulu.Reconcile.DisabledReason != reconcile.DisabledReasonNoProvider {
		t.Errorf("zulu reconcile = %+v, want the reconciler's disabled reason", zulu.Reconcile)
	}
	if len(zulu.URLs) != 1 || zulu.URLs[0].State != URLStateUnknown {
		t.Errorf("zulu urls = %+v, want one unknown URL", zulu.URLs)
	}

	alpha := sn.Targets[1]
	if !alpha.Owned || !alpha.Up {
		t.Errorf("alpha owned/up = %v/%v, want true/true", alpha.Owned, alpha.Up)
	}
	if alpha.LastPoll == nil || *alpha.LastPoll != pollAt.Format(time.RFC3339) {
		t.Errorf("alpha lastPoll = %v, want %s", alpha.LastPoll, pollAt.Format(time.RFC3339))
	}
	if alpha.LastPollDuration != 1.5 {
		t.Errorf("alpha lastPollDuration = %v, want 1.5 seconds", alpha.LastPollDuration)
	}
	if alpha.Firing != 3 || alpha.Suppressed != 1 {
		t.Errorf("alpha firing/suppressed = %d/%d, want 3/1", alpha.Firing, alpha.Suppressed)
	}
	if alpha.Sent != 12 || alpha.Failed != 1 || alpha.Dropped != 2 || alpha.QueueDepth != 3 {
		t.Errorf("alpha counters = %d/%d/%d/%d, want 12/1/2/3", alpha.Sent, alpha.Failed, alpha.Dropped, alpha.QueueDepth)
	}
	if alpha.LastSend == nil || *alpha.LastSend != sendAt.Format(time.RFC3339) {
		t.Errorf("alpha lastSend = %v, want %s", alpha.LastSend, sendAt.Format(time.RFC3339))
	}
	if len(alpha.URLs) != 2 {
		t.Fatalf("alpha urls = %+v, want two entries", alpha.URLs)
	}
	if alpha.URLs[0].State != URLStateUp || alpha.URLs[0].Error != "" {
		t.Errorf("alpha url 0 = %+v, want up without error", alpha.URLs[0])
	}
	if alpha.URLs[1].State != URLStateDown || alpha.URLs[1].Error != "connection refused" {
		t.Errorf("alpha url 1 = %+v, want down with the error text", alpha.URLs[1])
	}
	if !alpha.Reconcile.Enabled || alpha.Reconcile.Result != reconcile.ResultOK ||
		alpha.Reconcile.KeepAlerts != 4 || alpha.Reconcile.Matched != 3 || alpha.Reconcile.Resolved != 1 {
		t.Errorf("alpha reconcile = %+v, want the reconciler's attempt values", alpha.Reconcile)
	}
	if alpha.Reconcile.LastAttempt == nil || *alpha.Reconcile.LastAttempt != attemptAt.Format(time.RFC3339) {
		t.Errorf("alpha reconcile lastAttempt = %v, want %s", alpha.Reconcile.LastAttempt, attemptAt.Format(time.RFC3339))
	}
}

// Without a reconciler (reconciliation switched off) every target reports a
// null-free reconcile object with enabled false and the reason.
func TestSnapshotWithoutReconcilerReportsDisabled(t *testing.T) {
	c := New(testStart, testBuild)
	c.Attach(Sources{
		Targets: []string{"billing"},
		Poller:  fakePoller{statuses: []poller.Status{{Target: "billing"}}},
	})
	sn := c.Snapshot()
	if len(sn.Targets) != 1 {
		t.Fatalf("targets = %d, want 1", len(sn.Targets))
	}
	rec := sn.Targets[0].Reconcile
	if rec.Enabled {
		t.Error("reconcile enabled = true, want false without a reconciler")
	}
	if rec.DisabledReason != reconcileDisabledReason {
		t.Errorf("disabledReason = %q, want %q", rec.DisabledReason, reconcileDisabledReason)
	}
	if rec.LastAttempt != nil || rec.Result != "" {
		t.Errorf("reconcile lastAttempt/result = %v/%q, want null/empty before any attempt", rec.LastAttempt, rec.Result)
	}
}

// A target the sources do not know (the components were built before the
// configuration list was passed, or a source lags) still appears with zero
// values and the disabled reconcile object.
func TestSnapshotTargetUnknownToSources(t *testing.T) {
	c := New(testStart, testBuild)
	c.Attach(Sources{
		Targets: []string{"billing", "ghost"},
		Poller:  fakePoller{statuses: []poller.Status{{Target: "billing", Owned: true, Up: true}}},
	})
	sn := c.Snapshot()
	ghost := sn.Targets[1]
	if ghost.Name != "ghost" || ghost.Owned || ghost.Up || len(ghost.URLs) != 0 {
		t.Errorf("ghost entry = %+v, want zero values with an empty url list", ghost)
	}
	if ghost.LastPoll != nil || ghost.LastSend != nil {
		t.Error("ghost times must be null before any event")
	}
	if ghost.Reconcile.Enabled || ghost.Reconcile.DisabledReason != reconcileDisabledReason {
		t.Errorf("ghost reconcile = %+v, want disabled with the reason", ghost.Reconcile)
	}
}

func TestSnapshotKeepStateAggregation(t *testing.T) {
	sendAt := time.Date(2026, 2, 1, 10, 0, 0, 0, time.UTC)

	build := func(dispatcherStatuses []dispatcher.Status) Snapshot {
		c := New(testStart, testBuild)
		c.Attach(Sources{
			Targets:    []string{"a", "b"},
			Dispatcher: fakeDispatcher{statuses: dispatcherStatuses},
		})
		return c.Snapshot()
	}

	t.Run("unknown before any send attempt", func(t *testing.T) {
		sn := build([]dispatcher.Status{
			{Target: "a"},
			{Target: "b"},
		})
		if sn.Runtime.Keep.State != KeepStateUnknown {
			t.Errorf("keep state = %q, want unknown", sn.Runtime.Keep.State)
		}
		if sn.Runtime.Keep.LastError != "" {
			t.Errorf("keep lastError = %q, want empty", sn.Runtime.Keep.LastError)
		}
	})

	t.Run("error when the only attempt failed", func(t *testing.T) {
		// The first delivery attempt failed and nothing was ever sent: the
		// error must count even though LastSend is still zero.
		sn := build([]dispatcher.Status{
			{Target: "a", LastError: "keep is down"},
			{Target: "b"},
		})
		if sn.Runtime.Keep.State != KeepStateError {
			t.Errorf("keep state = %q, want error (the only attempt failed)", sn.Runtime.Keep.State)
		}
		want := fmt.Sprintf("target %q: keep is down", "a")
		if sn.Runtime.Keep.LastError != want {
			t.Errorf("keep lastError = %q, want %q", sn.Runtime.Keep.LastError, want)
		}
	})

	t.Run("ok after a successful send", func(t *testing.T) {
		sn := build([]dispatcher.Status{
			{Target: "a", LastSend: sendAt},
			{Target: "b"},
		})
		if sn.Runtime.Keep.State != KeepStateOK {
			t.Errorf("keep state = %q, want ok", sn.Runtime.Keep.State)
		}
	})

	t.Run("error when any last attempt failed", func(t *testing.T) {
		sn := build([]dispatcher.Status{
			{Target: "a", LastSend: sendAt},
			{Target: "b", LastSend: sendAt, LastError: "keep is down"},
		})
		if sn.Runtime.Keep.State != KeepStateError {
			t.Errorf("keep state = %q, want error", sn.Runtime.Keep.State)
		}
		want := fmt.Sprintf("target %q: keep is down", "b")
		if sn.Runtime.Keep.LastError != want {
			t.Errorf("keep lastError = %q, want %q", sn.Runtime.Keep.LastError, want)
		}
	})

	t.Run("error wins over ok", func(t *testing.T) {
		sn := build([]dispatcher.Status{
			{Target: "a", LastSend: sendAt, LastError: "retrying"},
			{Target: "b", LastSend: sendAt},
		})
		if sn.Runtime.Keep.State != KeepStateError {
			t.Errorf("keep state = %q, want error (the worst across targets)", sn.Runtime.Keep.State)
		}
	})
}

// A second Attach is a wiring bug and must be loud, not silent.
func TestAttachTwicePanics(t *testing.T) {
	c := New(testStart, testBuild)
	c.Attach(Sources{Targets: []string{"billing"}})
	defer func() {
		if recover() == nil {
			t.Error("second Attach did not panic")
		}
	}()
	c.Attach(Sources{Targets: []string{"billing"}})
}
