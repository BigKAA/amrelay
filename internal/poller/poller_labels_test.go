// Tests for the configured labels wiring in the poller: global and target
// label precedence, the decorated events (final labels, relayed fingerprint,
// source fields) including resolved events (FR-L5), untouched targets
// without labels, the override collapse through the poller and the
// per-target isolation of the labels.
package poller

import (
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/labels"
	"github.com/BigKAA/amrelay/internal/state"
)

// TestEventsCarryConfiguredLabels pins the full decoration through the
// poller: the target label wins over the global label on the same name, the
// firing event carries the final labels, the relayed fingerprint and the
// source fields, and the resolved event carries them too (FR-L5).
func TestEventsCarryConfiguredLabels(t *testing.T) {
	stub := newStubAM(t)
	alert := mkAlert("fp-1")
	alert.Labels["team"] = "from-am" // conflicts with both configured values
	stub.setScript(
		scriptStep{alerts: []alertmanager.Alert{alert}}, // poll 1: the alert appears
		scriptStep{alerts: []alertmanager.Alert{}},      // poll 2: first missing poll
		scriptStep{alerts: []alertmanager.Alert{}},      // poll 3: resolved
	)
	rec := &eventRecorder{}
	clock := newStepClock()
	target := testTarget("billing", 15*time.Millisecond, stub.url())
	target.Labels = map[string]string{"team": "target-team", "env": "prod"}
	cfg := testConfig(state.ModeClassic, 2, target)
	cfg.Labels = map[string]string{"team": "global-team", "extra": "global"} // the target team must win
	p, err := New(Options{Config: cfg, Events: rec.callback, Now: clock.Now})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	wantFinal := map[string]string{
		"alertname": "HighErrorRate",
		"instance":  "fp-1",
		"team":      "target-team",
		"env":       "prod",
		"extra":     "global",
	}
	wantSource := map[string]string{"alertname": "HighErrorRate", "instance": "fp-1", "team": "from-am"}
	wantRelayed := labels.Fingerprint("billing", wantFinal)

	batches := rec.waitBatches(t, 2)
	for _, b := range batches {
		if len(b.events) != 1 {
			t.Fatalf("batch from %s = %+v, want exactly one event", b.target, b.events)
		}
		e := b.events[0]
		if e.Alert.Key() != "fp-1" {
			t.Errorf("%s event key = %q, want the source fingerprint fp-1", e.Status, e.Alert.Key())
		}
		if !maps.Equal(e.Alert.Labels, wantFinal) {
			t.Errorf("%s event labels = %v, want %v", e.Status, e.Alert.Labels, wantFinal)
		}
		if e.Alert.Fingerprint != wantRelayed {
			t.Errorf("%s event fingerprint = %s, want the relayed %s", e.Status, e.Alert.Fingerprint, wantRelayed)
		}
		if !maps.Equal(e.Alert.SourceLabels, wantSource) {
			t.Errorf("%s event source labels = %v, want %v", e.Status, e.Alert.SourceLabels, wantSource)
		}
		if e.Alert.SourceFingerprint != "fp-1" {
			t.Errorf("%s event source fingerprint = %q, want fp-1", e.Status, e.Alert.SourceFingerprint)
		}
	}
	if batches[0].events[0].Status != state.StatusFiring {
		t.Fatalf("first event = %+v, want firing", batches[0].events[0])
	}
	if batches[1].events[0].Status != state.StatusResolved {
		t.Fatalf("second event = %+v, want resolved: the resolved event must carry the final labels too (FR-L5)", batches[1].events[0])
	}
}

// TestTargetWithoutLabelsUntouched pins the zero-config path through the
// poller: a target without configured labels relays the Alertmanager alert
// as is, with nil source fields and the original fingerprint.
func TestTargetWithoutLabelsUntouched(t *testing.T) {
	stub := newStubAM(t)
	stub.setAlerts(mkAlert("fp-1"))
	rec := &eventRecorder{}
	target := testTarget("billing", time.Minute, stub.url())
	p, err := New(Options{Config: testConfig(state.ModeClassic, 2, target), Events: rec.callback})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	batches := rec.waitBatches(t, 1)
	e := batches[0].events[0]
	if e.Alert.Key() != "fp-1" || e.Alert.Fingerprint != "fp-1" {
		t.Errorf("key/fingerprint = %q / %q, want the untouched fp-1", e.Alert.Key(), e.Alert.Fingerprint)
	}
	if e.Alert.SourceLabels != nil || e.Alert.SourceFingerprint != "" {
		t.Errorf("source fields = %v / %q, want the zero values without configured labels",
			e.Alert.SourceLabels, e.Alert.SourceFingerprint)
	}
	if !maps.Equal(e.Alert.Labels, map[string]string{"alertname": "HighErrorRate", "instance": "fp-1"}) {
		t.Errorf("labels = %v, want the Alertmanager labels untouched", e.Alert.Labels)
	}
}

// TestOverrideCollapseThroughPoller pins the collapse the Key() ordering
// exists for: two Alertmanager alerts that differ only in the overridden
// label produce two events with the same final label set and the same
// relayed fingerprint, and the poller counts both as firing.
func TestOverrideCollapseThroughPoller(t *testing.T) {
	stub := newStubAM(t)
	collapse := func(fp, amTeam string) alertmanager.Alert {
		a := mkAlert(fp)
		a.Labels = map[string]string{"alertname": "DiskFull", "team": amTeam}
		return a
	}
	stub.setAlerts(collapse("fp-a", "am-a"), collapse("fp-b", "am-b"))
	rec := &eventRecorder{}
	target := testTarget("billing", time.Minute, stub.url())
	cfg := testConfig(state.ModeClassic, 2, target)
	cfg.Labels = map[string]string{"team": "cfg-team"} // override (the default policy)
	p, err := New(Options{Config: cfg, Events: rec.callback})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	batches := rec.waitBatches(t, 1)
	events := batches[0].events
	if len(events) != 2 {
		t.Fatalf("events = %+v, want two firing events", events)
	}
	wantFinal := map[string]string{"alertname": "DiskFull", "team": "cfg-team"}
	wantRelayed := labels.Fingerprint("billing", wantFinal)
	seenKeys := map[string]bool{}
	for _, e := range events {
		if !maps.Equal(e.Alert.Labels, wantFinal) {
			t.Errorf("event labels = %v, want the collapsed %v", e.Alert.Labels, wantFinal)
		}
		if e.Alert.Fingerprint != wantRelayed {
			t.Errorf("event fingerprint = %s, want the shared relayed %s", e.Alert.Fingerprint, wantRelayed)
		}
		key := e.Alert.Key()
		if key != e.Alert.SourceFingerprint {
			t.Errorf("event key = %q, want the source fingerprint %q", key, e.Alert.SourceFingerprint)
		}
		if seenKeys[key] {
			t.Errorf("two alerts collapsed into one tracking key %q", key)
		}
		seenKeys[key] = true
	}
	if !seenKeys["fp-a"] || !seenKeys["fp-b"] {
		t.Errorf("tracking keys = %v, want fp-a and fp-b", seenKeys)
	}
	waitStatus(t, p, "billing", func(s Status) bool { return s.Firing == 2 })
}

// TestOverrideCollapseSurvivorResendThroughPoller pins the collapse
// resolution end to end through the Events callback: when exactly one of the
// two collapsed twins disappears, the tracker must not emit a resolved event
// for the shared relayed fingerprint - Keep deduplicates by it and would
// mark the surviving alert resolved while it still fires. The batch carries
// the survivor's firing event instead, with the final labels, the relayed
// fingerprint and the source fields.
func TestOverrideCollapseSurvivorResendThroughPoller(t *testing.T) {
	stub := newStubAM(t)
	stub.setScript(
		scriptStep{alerts: []alertmanager.Alert{collapseAlert("fp-a", "am-a"), collapseAlert("fp-b", "am-b")}}, // poll 1: both twins appear
		scriptStep{alerts: []alertmanager.Alert{collapseAlert("fp-b", "am-b")}},                                // poll 2: only B, first missing poll of A
		scriptStep{alerts: []alertmanager.Alert{collapseAlert("fp-b", "am-b")}},                                // poll 3: A resolves -> re-send of B
	)
	rec := &eventRecorder{}
	target := testTarget("billing", 15*time.Millisecond, stub.url())
	cfg := testConfig(state.ModeClassic, 2, target)
	cfg.Labels = map[string]string{"team": "cfg-team"} // override (the default policy)
	p, err := New(Options{Config: cfg, Events: rec.callback})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	batches := rec.waitBatches(t, 2)
	if len(batches) > 2 {
		t.Fatalf("got %d batches, want exactly two (firing pair, survivor re-send): %+v", len(batches), batches)
	}

	first := batches[0].events
	if len(first) != 2 {
		t.Fatalf("first batch = %+v, want two firing events", first)
	}
	seenKeys := map[string]bool{}
	for _, e := range first {
		if e.Status != state.StatusFiring || (e.Alert.Key() != "fp-a" && e.Alert.Key() != "fp-b") {
			t.Errorf("first batch event = %+v, want firing events keyed fp-a and fp-b", e)
		}
		seenKeys[e.Alert.Key()] = true
	}
	if !seenKeys["fp-a"] || !seenKeys["fp-b"] {
		t.Fatalf("first batch keys = %v, want fp-a and fp-b", seenKeys)
	}

	second := batches[1].events
	if len(second) != 1 {
		t.Fatalf("second batch = %+v, want exactly one event: the survivor re-send, no resolved event", second)
	}
	e := second[0]
	if e.Status != state.StatusFiring {
		t.Errorf("second batch status = %q, want firing: a resolved event for the shared fingerprint must never be emitted", e.Status)
	}
	if e.Alert.Key() != "fp-b" {
		t.Errorf("second batch key = %q, want the surviving fp-b", e.Alert.Key())
	}
	wantFinal := map[string]string{"alertname": "DiskFull", "team": "cfg-team"}
	if !maps.Equal(e.Alert.Labels, wantFinal) {
		t.Errorf("second batch labels = %v, want the collapsed %v", e.Alert.Labels, wantFinal)
	}
	if wantRelayed := labels.Fingerprint("billing", wantFinal); e.Alert.Fingerprint != wantRelayed {
		t.Errorf("second batch fingerprint = %s, want the shared relayed %s", e.Alert.Fingerprint, wantRelayed)
	}
	if e.Alert.SourceFingerprint != "fp-b" {
		t.Errorf("second batch source fingerprint = %q, want fp-b", e.Alert.SourceFingerprint)
	}
	waitStatus(t, p, "billing", func(s Status) bool { return s.Firing == 1 })
}

// TestTargetLabelMergerErrorPrefixNotDoubled pins the error text of an
// invalid conflict policy: NewMerger errors already start with "labels: ",
// so the poller must return them unwrapped - the user must never see the
// doubled "labels: labels:" prefix.
func TestTargetLabelMergerErrorPrefixNotDoubled(t *testing.T) {
	target := testTarget("billing", time.Minute, "https://am.example:9093")
	target.LabelConflict = "bogus"
	p, err := New(Options{Config: testConfig(state.ModeClassic, 2, target)})
	if err == nil {
		t.Fatal("New with an unknown conflict policy must fail")
	}
	if p != nil {
		t.Fatal("a failed New must return a nil poller")
	}
	msg := err.Error()
	if strings.Contains(msg, "labels: labels:") {
		t.Errorf("error text doubles the labels prefix: %q", msg)
	}
	if !strings.Contains(msg, "labels: unknown conflict policy") {
		t.Errorf("error text = %q, want the NewMerger message with its single labels prefix", msg)
	}
	if !strings.Contains(msg, `target "billing"`) {
		t.Errorf("error text = %q, want the target name", msg)
	}
}

// TestPerTargetLabelIsolation pins that the labels of one target never reach
// another: two targets relaying the same alert carry their own labels only.
func TestPerTargetLabelIsolation(t *testing.T) {
	first := newStubAM(t)
	first.setAlerts(mkAlert("fp-1"))
	second := newStubAM(t)
	second.setAlerts(mkAlert("fp-1"))
	rec := &eventRecorder{}

	t1 := testTarget("t-one", time.Minute, first.url())
	t1.Labels = map[string]string{"env": "one"}
	t2 := testTarget("t-two", time.Minute, second.url())
	t2.Labels = map[string]string{"env": "two"}
	p, err := New(Options{Config: testConfig(state.ModeClassic, 2, t1, t2), Events: rec.callback})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	batches := rec.waitBatches(t, 2)
	want := map[string]map[string]string{
		"t-one": {"alertname": "HighErrorRate", "instance": "fp-1", "env": "one"},
		"t-two": {"alertname": "HighErrorRate", "instance": "fp-1", "env": "two"},
	}
	seen := map[string]bool{}
	for _, b := range batches {
		labels, ok := want[b.target]
		if !ok {
			t.Fatalf("unexpected batch from %q", b.target)
		}
		seen[b.target] = true
		if len(b.events) != 1 {
			t.Fatalf("batch from %s = %+v, want one event", b.target, b.events)
		}
		got := b.events[0].Alert.Labels
		if !maps.Equal(got, labels) {
			t.Errorf("labels of %s = %v, want %v", b.target, got, labels)
		}
		other := "two"
		if b.target == "t-two" {
			other = "one"
		}
		if _, leak := got["env"]; leak && got["env"] == other {
			t.Errorf("the label of another target leaked into %s: %v", b.target, got)
		}
	}
	if len(seen) != 2 {
		t.Fatalf("batches arrived from %v, want both targets", seen)
	}
}
