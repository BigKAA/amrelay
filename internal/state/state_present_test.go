// Tests for Tracker.Present: the entries outside the missing countdown,
// sorted by relayed fingerprint, decorated alerts keeping their source
// fields for the silence API's fingerprint lookup.
package state

import (
	"reflect"
	"testing"

	"github.com/BigKAA/amrelay/internal/alertmanager"
)

func TestPresentListsOnlyCurrentEntriesSorted(t *testing.T) {
	t.Parallel()
	tr := newTestTracker(t, ModeFork, 2)

	// A decorated alert (relayed fingerprint fp-a, source fields set) and a
	// raw one (fp-z): Present must sort by relayed fingerprint and keep the
	// source fields of the decorated one.
	decorated := mkAlert("fp-a")
	decorated.SourceFingerprint = "src-1"
	decorated.SourceLabels = map[string]string{"alertname": "DiskFull", "team": "ops"}
	first := tr.Apply(Poll{Time: at(1), Alerts: []alertmanager.Alert{mkAlert("fp-z"), decorated}})
	if len(first) != 2 {
		t.Fatalf("first poll emitted %d events, want 2", len(first))
	}

	present := tr.Present()
	if len(present) != 2 || present[0].Fingerprint != "fp-a" || present[1].Fingerprint != "fp-z" {
		t.Fatalf("Present = %s, want fingerprints [fp-a fp-z]", fingerprintsOf(present))
	}
	if present[0].SourceFingerprint != "src-1" {
		t.Errorf("Present kept SourceFingerprint = %q, want src-1", present[0].SourceFingerprint)
	}
	if !reflect.DeepEqual(present[0].SourceLabels, map[string]string{"alertname": "DiskFull", "team": "ops"}) {
		t.Errorf("Present kept SourceLabels = %+v, want the originals", present[0].SourceLabels)
	}

	// fp-a misses one poll and enters the countdown: Present shrinks to the
	// survivor, while Len keeps both entries.
	if got := tr.Apply(Poll{Time: at(2), Alerts: []alertmanager.Alert{mkAlert("fp-z")}}); got != nil {
		t.Fatalf("countdown poll emitted %s", formatEvents(got))
	}
	present = tr.Present()
	if len(present) != 1 || present[0].Fingerprint != "fp-z" {
		t.Fatalf("Present during countdown = %s, want [fp-z]", fingerprintsOf(present))
	}
	if tr.Len() != 2 {
		t.Errorf("Len() during countdown = %d, want 2", tr.Len())
	}

	// The returned slice is a fresh copy: mutating it never changes what the
	// next call returns.
	present[0].Fingerprint = "mutated"
	if again := tr.Present(); again[0].Fingerprint != "fp-z" {
		t.Errorf("Present after mutation returned %q, want fp-z", again[0].Fingerprint)
	}

	fresh := &Tracker{}
	if empty := fresh.Present(); empty == nil || len(empty) != 0 {
		t.Errorf("fresh tracker Present = %+v, want an empty non-nil slice", empty)
	}
}

// fingerprintsOf renders the relayed fingerprints of a present slice for
// failure messages.
func fingerprintsOf(alerts []alertmanager.Alert) []string {
	out := make([]string, 0, len(alerts))
	for _, a := range alerts {
		out = append(out, a.Fingerprint)
	}
	return out
}
