// QA tests complementing state_test.go: endsAt must never drive resolution
// (FR-P4, the countdown counts polls, not alert expiry) and the scale budget
// of one Apply at the top of the operating range (5000 alerts per target).
package state

import (
	"fmt"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/alertmanager"
)

// TestPastEndsAtDoesNotDriveResolution pins the FR-P4 report point: an alert
// whose endsAt is already in the past stays firing for as long as the polls
// keep reporting it. Resolution is decided exclusively by the missing-poll
// countdown; Alertmanager rewrites endsAt on every send, so the field must
// not be interpreted.
func TestPastEndsAtDoesNotDriveResolution(t *testing.T) {
	t.Parallel()

	tr := newTestTracker(t, ModeFork, 2)
	past := baseTime.Add(-time.Hour)
	alert := mkAlert("fp-1", withEndsAt(past))

	runSequence(t, tr, []step{
		{
			desc: "an alert with an expired endsAt still fires",
			poll: Poll{Time: at(1), Alerts: []alertmanager.Alert{alert}},
			want: []Event{{Status: StatusFiring, Alert: alert, DetectedAt: at(1)}},
		},
		{
			desc: "the expired endsAt never resolves the alert while it is present",
			poll: Poll{Time: at(2), Alerts: []alertmanager.Alert{alert}},
		},
	})

	if _, _, ok := tr.Lookup("fp-1"); !ok {
		t.Fatal("the alert with the past endsAt must stay tracked while present")
	}
	if firing, _ := tr.Counts(); firing != 1 {
		t.Fatalf("Counts() firing = %d, want 1: a past endsAt must not remove the alert", firing)
	}
}

// TestApply5000TimingCeiling pins the scale budget of the state machine at
// the top of the operating range (5000 active alerts per target, one poll
// every 30s): the first Apply (5000 new alerts) and a no-change Apply must
// both finish far below one poll interval. The ceilings are deliberately
// generous; the numbers go to the log for the QA record, not to tight
// assertions that could flake on a slow machine. The test stays serial:
// AllocsPerRun needs GOMAXPROCS 1 and the timing numbers must not fight
// other tests.
func TestApply5000TimingCeiling(t *testing.T) {
	const count = 5000
	alerts := make([]alertmanager.Alert, 0, count)
	for i := 0; i < count; i++ {
		alerts = append(alerts, mkAlert(fmt.Sprintf("fp-%04d", i),
			withLabel("team", "ops"), withAnnotation("runbook_url", "https://runbook.example/ops")))
	}

	tr, err := NewTracker(Options{Mode: ModeFork, ResolveAfter: 2})
	if err != nil {
		t.Fatalf("NewTracker: %v", err)
	}

	// First sight: every alert produces an event.
	start := time.Now()
	first := tr.Apply(Poll{Time: baseTime, Alerts: alerts})
	firstElapsed := time.Since(start)
	if len(first) != count {
		t.Fatalf("first Apply emitted %d events, want %d", len(first), count)
	}
	const ceiling = 5 * time.Second
	if firstElapsed > ceiling {
		t.Errorf("first Apply over %d alerts took %s, want under %s", count, firstElapsed, ceiling)
	}

	// Steady state: a no-change poll over the same 5000 alerts, the case that
	// runs every poll_interval in production.
	start = time.Now()
	steady := tr.Apply(Poll{Time: baseTime.Add(time.Minute), Alerts: alerts})
	steadyElapsed := time.Since(start)
	if steady != nil {
		t.Fatalf("no-change Apply emitted %d events, want none", len(steady))
	}
	if steadyElapsed > ceiling {
		t.Errorf("no-change Apply over %d alerts took %s, want under %s", count, steadyElapsed, ceiling)
	}

	allocs := testing.AllocsPerRun(3, func() { _ = tr.Apply(Poll{Time: baseTime.Add(2 * time.Minute), Alerts: alerts}) })
	t.Logf("Apply over %d alerts: first sight %s, no change %s (ceiling %s), about %.0f allocations per no-change poll",
		count, firstElapsed, steadyElapsed, ceiling, allocs)
}
