// Tests for decorated alerts flowing through the tracker: two Alertmanager
// alerts that the labels merger collapses into one final label set and one
// relayed fingerprint stay two tracked entries and produce no flip-flop
// events.
package state

import (
	"maps"
	"testing"

	"github.com/BigKAA/amrelay/internal/alertmanager"
)

// TestDecoratedAlertsStayDistinctAfterCollapse feeds A, B, A, B where A and
// B are two Alertmanager alerts that differ only in a label the override
// policy collapses: both carry the same final label set and the same relayed
// fingerprint, and only their source fingerprints tell them apart. The
// tracker must keep them as two entries; otherwise their content changes
// would flip-flop every poll. After the two appearance events the repeated
// pair must stay silent.
func TestDecoratedAlertsStayDistinctAfterCollapse(t *testing.T) {
	t.Parallel()
	tr := newTestTracker(t, ModeClassic, 2)

	// decorated builds what the labels merger produces for one Alertmanager
	// alert under the override policy: SourceLabels and SourceFingerprint
	// keep the Alertmanager identity, Labels and Fingerprint carry the
	// collapsed final set and the relayed fingerprint (identical for both).
	decorated := func(fp, amTeam string) alertmanager.Alert {
		a := mkAlert(fp, withLabel("team", amTeam))
		a.SourceLabels = maps.Clone(a.Labels)
		a.SourceFingerprint = fp
		a.Labels = maps.Clone(a.Labels)
		a.Labels["team"] = "cfg-team"
		a.Fingerprint = "relayed-collapsed"
		return a
	}

	// fresh rebuilds the pair the way every poll delivers it: new alert
	// values, same identity and content.
	fresh := func() (alertmanager.Alert, alertmanager.Alert) {
		return decorated("fp-a", "am-a"), decorated("fp-b", "am-b")
	}

	// Poll 1 introduces both alerts; the polls after alternate their order
	// (A,B then B,A then A,B), which is exactly the flip-flop an
	// implementation that keys by the collapsed identity would produce.
	a1, b1 := fresh()
	first := tr.Apply(Poll{Time: at(1), Alerts: []alertmanager.Alert{a1, b1}})
	if len(first) != 2 || first[0].Alert.Key() != "fp-a" || first[1].Alert.Key() != "fp-b" {
		t.Fatalf("first batch = %s, want firing events keyed fp-a and fp-b in poll order", formatEvents(first))
	}
	b2, a2 := fresh()
	if got := tr.Apply(Poll{Time: at(2), Alerts: []alertmanager.Alert{b2, a2}}); len(got) != 0 {
		t.Fatalf("swapped repeat produced %s, want no events", formatEvents(got))
	}
	a3, b3 := fresh()
	if got := tr.Apply(Poll{Time: at(3), Alerts: []alertmanager.Alert{a3, b3}}); len(got) != 0 {
		t.Fatalf("repeated pair produced %s, want no events", formatEvents(got))
	}

	if tr.Len() != 2 {
		t.Fatalf("tracked entries = %d, want 2: the collapsed alerts must stay distinct", tr.Len())
	}
	firing, suppressed := tr.Counts()
	if firing != 2 || suppressed != 0 {
		t.Fatalf("counts = %d firing / %d suppressed, want 2 / 0", firing, suppressed)
	}
}
