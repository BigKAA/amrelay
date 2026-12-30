// Tests for decorated alerts flowing through the tracker: two Alertmanager
// alerts that the labels merger collapses into one final label set and one
// relayed fingerprint stay two tracked entries and produce no flip-flop
// events, and the resolution of one collapsed twin re-sends the survivor
// instead of emitting a resolved event for the shared fingerprint.
package state

import (
	"maps"
	"reflect"
	"testing"

	"github.com/BigKAA/amrelay/internal/alertmanager"
)

// collapsedTwin builds what the labels merger produces for one Alertmanager
// alert under the override policy: SourceLabels and SourceFingerprint keep
// the Alertmanager identity, Labels and Fingerprint carry the collapsed final
// set and the relayed fingerprint (identical for every twin of the pair). The
// twins differ only in the overridden team label, so after decoration only
// their source fingerprints tell them apart.
func collapsedTwin(fp, amTeam string) alertmanager.Alert {
	a := mkAlert(fp, withLabel("team", amTeam))
	a.SourceLabels = maps.Clone(a.Labels)
	a.SourceFingerprint = fp
	a.Labels = maps.Clone(a.Labels)
	a.Labels["team"] = "cfg-team"
	a.Fingerprint = "relayed-collapsed"
	return a
}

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

// TestCollapsedTwinResolutionResendsSurvivor pins the collapse resolution:
// when exactly one of the two collapsed twins disappears, the tracker must
// not emit a resolved event for the shared relayed fingerprint (Keep
// deduplicates by it and would mark the surviving alert resolved), but must
// re-send the survivor with its current status and content instead. The
// survivor stays tracked, and when it disappears later it resolves normally.
func TestCollapsedTwinResolutionResendsSurvivor(t *testing.T) {
	t.Parallel()
	tr := newTestTracker(t, ModeClassic, 2)

	// Poll 1: both twins appear as two firing events keyed by their source
	// fingerprints.
	a, b := collapsedTwin("fp-a", "am-a"), collapsedTwin("fp-b", "am-b")
	first := tr.Apply(Poll{Time: at(1), Alerts: []alertmanager.Alert{a, b}})
	if len(first) != 2 || first[0].Alert.Key() != "fp-a" || first[1].Alert.Key() != "fp-b" {
		t.Fatalf("first batch = %s, want two firing events keyed fp-a and fp-b", formatEvents(first))
	}

	// Poll 2: only B is present; the first missing poll of A emits nothing.
	if got := tr.Apply(Poll{Time: at(2), Alerts: []alertmanager.Alert{collapsedTwin("fp-b", "am-b")}}); len(got) != 0 {
		t.Fatalf("first missing poll emitted %s, want nothing", formatEvents(got))
	}

	// Poll 3: A reaches the threshold while B still fires. Exactly one event:
	// a re-send of B, firing, with B's content and no EndsAt overwrite.
	resend := tr.Apply(Poll{Time: at(3), Alerts: []alertmanager.Alert{collapsedTwin("fp-b", "am-b")}})
	want := []Event{{Status: StatusFiring, Alert: collapsedTwin("fp-b", "am-b"), DetectedAt: at(3)}}
	if !reflect.DeepEqual(resend, want) {
		t.Fatalf("twin resolution batch\n got %s\nwant %s (exactly one re-send of the survivor, no resolved event)", formatEvents(resend), formatEvents(want))
	}

	// The survivor stays tracked as present.
	if tr.Len() != 1 {
		t.Fatalf("Len() = %d, want 1: the survivor stays tracked", tr.Len())
	}
	if firing, _ := tr.Counts(); firing != 1 {
		t.Fatalf("Counts() firing = %d, want 1", firing)
	}
	alert, status, ok := tr.Lookup("fp-b")
	if !ok || status != StatusFiring || !reflect.DeepEqual(alert, collapsedTwin("fp-b", "am-b")) {
		t.Fatalf("Lookup(fp-b) = (%+v, %q, %v), want the survivor still tracked firing", alert, status, ok)
	}

	// Poll 4: the survivor goes absent, first missing poll emits nothing.
	if got := tr.Apply(Poll{Time: at(4)}); len(got) != 0 {
		t.Fatalf("first missing poll of the survivor emitted %s, want nothing", formatEvents(got))
	}

	// Poll 5: nothing present shares the relayed fingerprint any more, so B
	// resolves exactly like a plain alert.
	gone := tr.Apply(Poll{Time: at(5)})
	wantResolved := collapsedTwin("fp-b", "am-b")
	wantResolved.EndsAt = at(5)
	wantGone := []Event{{Status: StatusResolved, Alert: wantResolved, DetectedAt: at(5)}}
	if !reflect.DeepEqual(gone, wantGone) {
		t.Fatalf("survivor resolution batch\n got %s\nwant %s", formatEvents(gone), formatEvents(wantGone))
	}
	if tr.Len() != 0 {
		t.Fatalf("Len() after the survivor resolves = %d, want 0", tr.Len())
	}
}

// TestCollapsedTwinsVanishingTogetherResolveTwice pins the symmetric case:
// when both twins disappear in the same cycle, no survivor exists and both
// entries resolve with their own resolved events.
func TestCollapsedTwinsVanishingTogetherResolveTwice(t *testing.T) {
	t.Parallel()
	tr := newTestTracker(t, ModeClassic, 2)

	a, b := collapsedTwin("fp-a", "am-a"), collapsedTwin("fp-b", "am-b")
	if got := tr.Apply(Poll{Time: at(1), Alerts: []alertmanager.Alert{a, b}}); len(got) != 2 {
		t.Fatalf("first batch = %s, want two firing events", formatEvents(got))
	}
	if got := tr.Apply(Poll{Time: at(2)}); len(got) != 0 {
		t.Fatalf("first missing poll emitted %s, want nothing", formatEvents(got))
	}
	got := tr.Apply(Poll{Time: at(3)})
	wantA := collapsedTwin("fp-a", "am-a")
	wantA.EndsAt = at(3)
	wantB := collapsedTwin("fp-b", "am-b")
	wantB.EndsAt = at(3)
	want := []Event{
		{Status: StatusResolved, Alert: wantA, DetectedAt: at(3)},
		{Status: StatusResolved, Alert: wantB, DetectedAt: at(3)},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("joint resolution batch\n got %s\nwant %s (two resolved events, keys sorted)", formatEvents(got), formatEvents(want))
	}
	if tr.Len() != 0 {
		t.Fatalf("Len() after the joint resolution = %d, want 0", tr.Len())
	}
}

// TestCollapsedTwinSurvivorContentChangeInResolveCycle pins the overlap of
// the survivor's own transition with the twin's resolution: B changes its
// content in the same poll in which A resolves, so B already produced its
// event of the cycle and the resolution must not add a second one.
func TestCollapsedTwinSurvivorContentChangeInResolveCycle(t *testing.T) {
	t.Parallel()
	tr := newTestTracker(t, ModeClassic, 1) // a single missing poll resolves

	a, b := collapsedTwin("fp-a", "am-a"), collapsedTwin("fp-b", "am-b")
	if got := tr.Apply(Poll{Time: at(1), Alerts: []alertmanager.Alert{a, b}}); len(got) != 2 {
		t.Fatalf("first batch = %s, want two firing events", formatEvents(got))
	}

	changed := collapsedTwin("fp-b", "am-b")
	changed.Annotations = map[string]string{"summary": "changed summary"}
	got := tr.Apply(Poll{Time: at(2), Alerts: []alertmanager.Alert{changed}})
	want := []Event{{Status: StatusFiring, Alert: changed, DetectedAt: at(2)}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("content change plus twin resolution batch\n got %s\nwant %s (exactly one event for the survivor)", formatEvents(got), formatEvents(want))
	}
	if tr.Len() != 1 {
		t.Fatalf("Len() = %d, want 1: only the survivor stays tracked", tr.Len())
	}
}

// TestCollapsedTwinSurvivorRefreshInResolveCycle pins the same overlap for a
// refresh poll: the refresh re-sends the survivor in step one, so the twin's
// resolution in the same cycle must not emit anything extra.
func TestCollapsedTwinSurvivorRefreshInResolveCycle(t *testing.T) {
	t.Parallel()
	tr := newTestTracker(t, ModeClassic, 1)

	a, b := collapsedTwin("fp-a", "am-a"), collapsedTwin("fp-b", "am-b")
	if got := tr.Apply(Poll{Time: at(1), Alerts: []alertmanager.Alert{a, b}}); len(got) != 2 {
		t.Fatalf("first batch = %s, want two firing events", formatEvents(got))
	}

	got := tr.Apply(Poll{Time: at(2), Refresh: true, Alerts: []alertmanager.Alert{collapsedTwin("fp-b", "am-b")}})
	want := []Event{{Status: StatusFiring, Alert: collapsedTwin("fp-b", "am-b"), DetectedAt: at(2)}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("refresh plus twin resolution batch\n got %s\nwant %s (exactly one event for the survivor)", formatEvents(got), formatEvents(want))
	}
	if _, _, ok := tr.Lookup("fp-a"); ok {
		t.Fatal("the resolved twin stays tracked")
	}
	if tr.Len() != 1 {
		t.Fatalf("Len() = %d, want 1", tr.Len())
	}
}

// TestRawAlertResolutionUnchanged pins the regression guard of the twin fix:
// raw undecorated alerts resolve exactly as before, because Alertmanager
// fingerprints are unique per label set and no present entry shares one. Two
// raw alerts with hand-made empty fingerprints stay independent too: the
// empty relayed fingerprint never matches, so the absent one still resolves.
func TestRawAlertResolutionUnchanged(t *testing.T) {
	t.Parallel()

	t.Run("a raw alert resolves next to a present one", func(t *testing.T) {
		t.Parallel()
		tr := newTestTracker(t, ModeClassic, 1)
		if got := tr.Apply(Poll{Time: at(1), Alerts: []alertmanager.Alert{mkAlert("fp-1"), mkAlert("fp-2")}}); len(got) != 2 {
			t.Fatalf("first batch = %s, want two firing events", formatEvents(got))
		}
		got := tr.Apply(Poll{Time: at(2), Alerts: []alertmanager.Alert{mkAlert("fp-2")}})
		want := mkAlert("fp-1")
		want.EndsAt = at(2)
		wantEvents := []Event{{Status: StatusResolved, Alert: want, DetectedAt: at(2)}}
		if !reflect.DeepEqual(got, wantEvents) {
			t.Fatalf("raw resolution batch\n got %s\nwant %s (one resolved event, no re-send)", formatEvents(got), formatEvents(wantEvents))
		}
	})

	t.Run("raw alerts with empty fingerprints never match", func(t *testing.T) {
		t.Parallel()
		tr := newTestTracker(t, ModeClassic, 1)
		bare := func(instance string) alertmanager.Alert {
			a := mkAlert("")
			a.Labels = map[string]string{"alertname": "HandMade", "instance": instance}
			return a
		}
		if got := tr.Apply(Poll{Time: at(1), Alerts: []alertmanager.Alert{bare("one"), bare("two")}}); len(got) != 2 {
			t.Fatalf("first batch = %s, want two firing events with distinct label-hash keys", formatEvents(got))
		}
		got := tr.Apply(Poll{Time: at(2), Alerts: []alertmanager.Alert{bare("two")}})
		want := bare("one")
		want.EndsAt = at(2)
		wantEvents := []Event{{Status: StatusResolved, Alert: want, DetectedAt: at(2)}}
		if !reflect.DeepEqual(got, wantEvents) {
			t.Fatalf("empty-fingerprint resolution batch\n got %s\nwant %s (the absent alert resolves, no re-send of the present one)", formatEvents(got), formatEvents(wantEvents))
		}
		if tr.Len() != 1 {
			t.Fatalf("Len() = %d, want 1", tr.Len())
		}
	})
}

// TestCollapsedTwinsSurvivorIsSmallestKey pins the deterministic survivor
// choice: three collapsed alerts, one absent twin resolving while two present
// twins share the relayed fingerprint. Exactly one re-send goes out, and it
// carries the present twin with the smallest key.
func TestCollapsedTwinsSurvivorIsSmallestKey(t *testing.T) {
	t.Parallel()
	tr := newTestTracker(t, ModeClassic, 2)

	a, b, c := collapsedTwin("fp-a", "am-a"), collapsedTwin("fp-b", "am-b"), collapsedTwin("fp-c", "am-c")
	if got := tr.Apply(Poll{Time: at(1), Alerts: []alertmanager.Alert{c, a, b}}); len(got) != 3 {
		t.Fatalf("first batch = %s, want three firing events", formatEvents(got))
	}

	// Poll 2: A is missing for the first time, B and C stay present.
	present := []alertmanager.Alert{collapsedTwin("fp-c", "am-c"), collapsedTwin("fp-b", "am-b")}
	if got := tr.Apply(Poll{Time: at(2), Alerts: present}); len(got) != 0 {
		t.Fatalf("first missing poll emitted %s, want nothing", formatEvents(got))
	}

	// Poll 3: A resolves. The survivor is B ("fp-b" < "fp-c") whatever the
	// poll order or the map iteration order.
	present = []alertmanager.Alert{collapsedTwin("fp-c", "am-c"), collapsedTwin("fp-b", "am-b")}
	got := tr.Apply(Poll{Time: at(3), Alerts: present})
	want := []Event{{Status: StatusFiring, Alert: collapsedTwin("fp-b", "am-b"), DetectedAt: at(3)}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("smallest-key survivor batch\n got %s\nwant %s (exactly one re-send, keyed fp-b)", formatEvents(got), formatEvents(want))
	}
	if tr.Len() != 2 {
		t.Fatalf("Len() = %d, want 2: the two present twins stay tracked", tr.Len())
	}
}

// TestCollapsedTwinsTwoAbsentOneSurvivor pins two absent twins resolving in
// one cycle against one present survivor: both absent entries go away, and
// the survivor is re-sent exactly once, not once per resolved twin.
func TestCollapsedTwinsTwoAbsentOneSurvivor(t *testing.T) {
	t.Parallel()
	tr := newTestTracker(t, ModeClassic, 2)

	a, b, c := collapsedTwin("fp-a", "am-a"), collapsedTwin("fp-b", "am-b"), collapsedTwin("fp-c", "am-c")
	if got := tr.Apply(Poll{Time: at(1), Alerts: []alertmanager.Alert{a, b, c}}); len(got) != 3 {
		t.Fatalf("first batch = %s, want three firing events", formatEvents(got))
	}

	// Poll 2: A and B are missing for the first time, C stays present.
	if got := tr.Apply(Poll{Time: at(2), Alerts: []alertmanager.Alert{collapsedTwin("fp-c", "am-c")}}); len(got) != 0 {
		t.Fatalf("first missing poll emitted %s, want nothing", formatEvents(got))
	}

	// Poll 3: A and B resolve together.
	got := tr.Apply(Poll{Time: at(3), Alerts: []alertmanager.Alert{collapsedTwin("fp-c", "am-c")}})
	want := []Event{{Status: StatusFiring, Alert: collapsedTwin("fp-c", "am-c"), DetectedAt: at(3)}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("two absent twins batch\n got %s\nwant %s (exactly one re-send of the survivor)", formatEvents(got), formatEvents(want))
	}
	if tr.Len() != 1 {
		t.Fatalf("Len() = %d, want 1: only the survivor stays tracked", tr.Len())
	}
	if _, _, ok := tr.Lookup("fp-a"); ok {
		t.Fatal("fp-a is still tracked after resolving")
	}
	if _, _, ok := tr.Lookup("fp-b"); ok {
		t.Fatal("fp-b is still tracked after resolving")
	}
}
