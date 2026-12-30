// QA tests complementing poller_labels_test.go: the global-target precedence
// chain across two targets at once, the keep and override policies on the
// same colliding data through the poller, the override collapse through the
// resolved phase, the key agreement between the client union and the state
// tracker when labels are configured, and the decorated suppressed event
// (every event of the target carries the final labels, FR-L5).
package poller

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"sort"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/labels"
	"github.com/BigKAA/amrelay/internal/state"
)

// documentedRelayedFingerprint computes the relayed fingerprint over the
// documented bytes WITHOUT calling labels.Fingerprint: SHA-256 over the
// target name and the sorted name=value pairs, every piece joined with the
// single byte 0xFF. It is the independent oracle of the cross-target checks.
func documentedRelayedFingerprint(target string, labelSet map[string]string) string {
	pairs := make([]string, 0, len(labelSet))
	for name, value := range labelSet {
		pairs = append(pairs, name+"="+value)
	}
	sort.Strings(pairs)
	var buf bytes.Buffer
	buf.WriteString(target)
	for _, pair := range pairs {
		buf.WriteByte(0xff)
		buf.WriteString(pair)
	}
	sum := sha256.Sum256(buf.Bytes())
	return hex.EncodeToString(sum[:])
}

// TestQARelayedFingerprintsDifferAcrossTargets pins the cross-target
// inequality through the poller: two targets with the same configured labels
// relay the same alert under different relayed fingerprints, so two targets
// can never deduplicate each other away in Keep, and each fingerprint equals
// the independent SHA-256 computation over the documented bytes (and the
// labels.Fingerprint value over the same inputs).
func TestQARelayedFingerprintsDifferAcrossTargets(t *testing.T) {
	first := newStubAM(t)
	first.setAlerts(mkAlert("fp-1"))
	second := newStubAM(t)
	second.setAlerts(mkAlert("fp-1"))
	rec := &eventRecorder{}

	t1 := testTarget("t-one", time.Minute, first.url())
	t2 := testTarget("t-two", time.Minute, second.url())
	cfg := testConfig(state.ModeClassic, 2, t1, t2)
	cfg.Labels = map[string]string{"env": "prod"} // the same configured labels for both targets
	p, err := New(Options{Config: cfg, Events: rec.callback})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	batches := rec.waitBatches(t, 2)
	wantFinal := map[string]string{"alertname": "HighErrorRate", "instance": "fp-1", "env": "prod"}
	wantOne := documentedRelayedFingerprint("t-one", wantFinal)
	wantTwo := documentedRelayedFingerprint("t-two", wantFinal)
	if wantOne == wantTwo {
		t.Fatalf("the documented bytes of t-one and t-two hash to the same value %s: the oracle itself is broken", wantOne)
	}
	if wantOne != labels.Fingerprint("t-one", wantFinal) || wantTwo != labels.Fingerprint("t-two", wantFinal) {
		t.Fatalf("the documented byte format and labels.Fingerprint disagree: %s / %s vs %s / %s",
			wantOne, wantTwo, labels.Fingerprint("t-one", wantFinal), labels.Fingerprint("t-two", wantFinal))
	}

	got := map[string]string{}
	for _, b := range batches {
		if len(b.events) != 1 {
			t.Fatalf("batch from %s = %+v, want one event", b.target, b.events)
		}
		e := b.events[0]
		if !maps.Equal(e.Alert.Labels, wantFinal) {
			t.Errorf("labels of %s = %v, want %v", b.target, e.Alert.Labels, wantFinal)
		}
		got[b.target] = e.Alert.Fingerprint
	}
	if len(got) != 2 {
		t.Fatalf("batches arrived from %v, want both targets", got)
	}
	if fp := got["t-one"]; fp != wantOne {
		t.Errorf("relayed fingerprint of t-one = %s, want the independently computed %s", fp, wantOne)
	}
	if fp := got["t-two"]; fp != wantTwo {
		t.Errorf("relayed fingerprint of t-two = %s, want the independently computed %s", fp, wantTwo)
	}
}

// collidingAlert builds an alert whose team label collides with a configured
// team label; every call returns fresh maps.
func collidingAlert(fp, team string) alertmanager.Alert {
	return alertmanager.Alert{
		Labels:      map[string]string{"alertname": "HighErrorRate", "instance": fp, "team": team},
		Annotations: map[string]string{"summary": "summary " + fp},
		StartsAt:    baseTime,
		Fingerprint: fp,
		Status:      alertmanager.Status{State: "active"},
	}
}

// TestQAGlobalTargetPrecedenceChain pins FR-L1 as one chain through the
// poller: a global label reaches every target, a target that names the same
// label wins over the global value, a target without its own labels inherits
// the global value, and the two targets never see each other's values. The
// polled alerts carry no such labels at all, so both merges are pure adds.
func TestQAGlobalTargetPrecedenceChain(t *testing.T) {
	first := newStubAM(t)
	first.setAlerts(mkAlert("fp-1"))
	second := newStubAM(t)
	second.setAlerts(mkAlert("fp-1"))
	rec := &eventRecorder{}

	overriding := testTarget("t-override", time.Minute, first.url())
	overriding.Labels = map[string]string{"env": "target-env"}
	inheriting := testTarget("t-inherit", time.Minute, second.url())
	cfg := testConfig(state.ModeClassic, 2, overriding, inheriting)
	cfg.Labels = map[string]string{"env": "global-env", "extra": "global"}

	p, err := New(Options{Config: cfg, Events: rec.callback})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	batches := rec.waitBatches(t, 2)
	want := map[string]map[string]string{
		"t-override": {"alertname": "HighErrorRate", "instance": "fp-1", "env": "target-env", "extra": "global"},
		"t-inherit":  {"alertname": "HighErrorRate", "instance": "fp-1", "env": "global-env", "extra": "global"},
	}
	wantSource := map[string]string{"alertname": "HighErrorRate", "instance": "fp-1"}
	seen := map[string]bool{}
	for _, b := range batches {
		wantLabels, ok := want[b.target]
		if !ok {
			t.Fatalf("unexpected batch from %q", b.target)
		}
		seen[b.target] = true
		if len(b.events) != 1 {
			t.Fatalf("batch from %s = %+v, want one event", b.target, b.events)
		}
		e := b.events[0]
		if !maps.Equal(e.Alert.Labels, wantLabels) {
			t.Errorf("labels of %s = %v, want %v", b.target, e.Alert.Labels, wantLabels)
		}
		if !maps.Equal(e.Alert.SourceLabels, wantSource) {
			t.Errorf("source labels of %s = %v, want the original %v: labels are configured, so the source fields are set",
				b.target, e.Alert.SourceLabels, wantSource)
		}
		if e.Alert.SourceFingerprint != "fp-1" {
			t.Errorf("source fingerprint of %s = %q, want fp-1", b.target, e.Alert.SourceFingerprint)
		}
		if e.Alert.Key() != "fp-1" {
			t.Errorf("key of %s = %q, want the alertmanager fingerprint fp-1", b.target, e.Alert.Key())
		}
		if wantFp := labels.Fingerprint(b.target, wantLabels); e.Alert.Fingerprint != wantFp {
			t.Errorf("fingerprint of %s = %s, want the relayed %s over its own final set", b.target, e.Alert.Fingerprint, wantFp)
		}
	}
	if len(seen) != 2 {
		t.Fatalf("batches arrived from %v, want both targets", seen)
	}
}

// TestQAGlobalConflictKeepVsOverrideThroughPoller pins FR-L2 through the
// poller on the same colliding data: a global label collides with an
// Alertmanager label, one target runs override and the other keep. The final
// label sets of the two events must differ exactly in that label, the
// fingerprint is recomputed only on the target whose final set changed, and
// both events carry the source fields (FR-F3).
func TestQAGlobalConflictKeepVsOverrideThroughPoller(t *testing.T) {
	overrideStub := newStubAM(t)
	overrideStub.setAlerts(collidingAlert("fp-1", "am-team"))
	keepStub := newStubAM(t)
	keepStub.setAlerts(collidingAlert("fp-1", "am-team"))
	rec := &eventRecorder{}

	overrideTarget := testTarget("t-override", time.Minute, overrideStub.url())
	overrideTarget.LabelConflict = "override"
	keepTarget := testTarget("t-keep", time.Minute, keepStub.url())
	keepTarget.LabelConflict = "keep"
	cfg := testConfig(state.ModeClassic, 2, overrideTarget, keepTarget)
	cfg.Labels = map[string]string{"team": "cfg-team"} // collides with the alertmanager label

	p, err := New(Options{Config: cfg, Events: rec.callback})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	batches := rec.waitBatches(t, 2)
	byTarget := map[string]state.Event{}
	for _, b := range batches {
		if len(b.events) != 1 {
			t.Fatalf("batch from %s = %+v, want one event", b.target, b.events)
		}
		byTarget[b.target] = b.events[0]
	}
	if len(byTarget) != 2 {
		t.Fatalf("batches arrived from %v, want both targets", byTarget)
	}

	wantSource := map[string]string{"alertname": "HighErrorRate", "instance": "fp-1", "team": "am-team"}
	wantOverride := map[string]string{"alertname": "HighErrorRate", "instance": "fp-1", "team": "cfg-team"}
	wantKeep := map[string]string{"alertname": "HighErrorRate", "instance": "fp-1", "team": "am-team"}

	overrideEvent, ok := byTarget["t-override"]
	if !ok {
		t.Fatalf("no event from t-override: %v", byTarget)
	}
	if !maps.Equal(overrideEvent.Alert.Labels, wantOverride) {
		t.Errorf("override labels = %v, want %v", overrideEvent.Alert.Labels, wantOverride)
	}
	if wantFp := labels.Fingerprint("t-override", wantOverride); overrideEvent.Alert.Fingerprint != wantFp {
		t.Errorf("override fingerprint = %s, want the recomputed %s", overrideEvent.Alert.Fingerprint, wantFp)
	}

	keepEvent, ok := byTarget["t-keep"]
	if !ok {
		t.Fatalf("no event from t-keep: %v", byTarget)
	}
	if !maps.Equal(keepEvent.Alert.Labels, wantKeep) {
		t.Errorf("keep labels = %v, want %v", keepEvent.Alert.Labels, wantKeep)
	}
	if keepEvent.Alert.Fingerprint != "fp-1" {
		t.Errorf("keep fingerprint = %s, want the alertmanager fp-1: the final set did not change", keepEvent.Alert.Fingerprint)
	}

	// Both events key on the source fingerprint and carry the source fields.
	for name, e := range map[string]state.Event{"t-override": overrideEvent, "t-keep": keepEvent} {
		if e.Alert.Key() != "fp-1" {
			t.Errorf("%s key = %q, want the alertmanager fingerprint fp-1", name, e.Alert.Key())
		}
		if !maps.Equal(e.Alert.SourceLabels, wantSource) {
			t.Errorf("%s source labels = %v, want %v", name, e.Alert.SourceLabels, wantSource)
		}
		if e.Alert.SourceFingerprint != "fp-1" {
			t.Errorf("%s source fingerprint = %q, want fp-1", name, e.Alert.SourceFingerprint)
		}
	}

	// The two final sets differ exactly in the colliding name: every name of
	// one set appears in the other, and only team carries different values.
	for key, value := range wantOverride {
		keepValue, shared := wantKeep[key]
		if !shared {
			t.Errorf("the override set carries %q that the keep set does not: the sets differ beyond the colliding name", key)
			continue
		}
		wantDifferent := key == "team"
		if (value != keepValue) != wantDifferent {
			t.Errorf("label %q: override=%q keep=%q, differ=%v, want differ=%v", key, value, keepValue, value != keepValue, wantDifferent)
		}
	}
	for key := range wantKeep {
		if _, shared := wantOverride[key]; !shared {
			t.Errorf("the keep set carries %q that the override set does not: the sets differ beyond the colliding name", key)
		}
	}
}

// collapseAlert builds one of the two alerts of the collapse scenario: the
// pair differs only in the team label the override policy replaces, so after
// decoration both carry an identical final label set. Every call returns
// fresh maps.
func collapseAlert(fp, amTeam string) alertmanager.Alert {
	return alertmanager.Alert{
		Labels:      map[string]string{"alertname": "DiskFull", "team": amTeam},
		Annotations: map[string]string{"summary": "summary " + fp},
		StartsAt:    baseTime,
		Fingerprint: fp,
		Status:      alertmanager.Status{State: "active"},
	}
}

// TestQAOverrideCollapseResolvedEndToEnd pins the whole life of an override
// collapse through the poller: two Alertmanager alerts differing only in the
// overridden label arrive as two distinct firing events of one batch with
// identical final labels and one shared relayed fingerprint but different
// source fingerprints; after both vanish the target emits two resolved
// events with the same final labels, the same relayed fingerprint and their
// own source fingerprints. Nothing is lost between firing and resolved.
func TestQAOverrideCollapseResolvedEndToEnd(t *testing.T) {
	stub := newStubAM(t)
	stub.setScript(
		// poll 1: both alerts appear; poll 2: first missing poll; poll 3: resolved.
		scriptStep{alerts: []alertmanager.Alert{collapseAlert("fp-a", "am-a"), collapseAlert("fp-b", "am-b")}},
		scriptStep{alerts: []alertmanager.Alert{}},
		scriptStep{alerts: []alertmanager.Alert{}},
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
		t.Fatalf("got %d batches, want exactly two (firing, resolved)", len(batches))
	}

	wantFinal := map[string]string{"alertname": "DiskFull", "team": "cfg-team"}
	wantRelayed := labels.Fingerprint("billing", wantFinal)

	firing := batches[0].events
	if len(firing) != 2 {
		t.Fatalf("first batch = %+v, want two firing events", firing)
	}
	seenKeys := map[string]bool{}
	for _, e := range firing {
		if e.Status != state.StatusFiring {
			t.Errorf("first batch status = %q, want firing", e.Status)
		}
		if !maps.Equal(e.Alert.Labels, wantFinal) {
			t.Errorf("final labels = %v, want the identical %v", e.Alert.Labels, wantFinal)
		}
		if e.Alert.Fingerprint != wantRelayed {
			t.Errorf("relayed fingerprint = %s, want the shared %s", e.Alert.Fingerprint, wantRelayed)
		}
		if e.Alert.Key() != e.Alert.SourceFingerprint {
			t.Errorf("key = %q, want the source fingerprint %q", e.Alert.Key(), e.Alert.SourceFingerprint)
		}
		if seenKeys[e.Alert.Key()] {
			t.Errorf("two alerts collapsed into one tracking key %q", e.Alert.Key())
		}
		seenKeys[e.Alert.Key()] = true
	}
	if !seenKeys["fp-a"] || !seenKeys["fp-b"] {
		t.Fatalf("tracking keys = %v, want fp-a and fp-b", seenKeys)
	}

	resolved := batches[1].events
	if len(resolved) != 2 {
		t.Fatalf("second batch = %+v, want two resolved events", resolved)
	}
	seenKeys = map[string]bool{}
	for _, e := range resolved {
		if e.Status != state.StatusResolved {
			t.Errorf("second batch status = %q, want resolved", e.Status)
		}
		if e.Alert.EndsAt.IsZero() {
			t.Errorf("resolved alert carries no endsAt: %+v", e.Alert)
		}
		if !maps.Equal(e.Alert.Labels, wantFinal) {
			t.Errorf("resolved labels = %v, want the final %v", e.Alert.Labels, wantFinal)
		}
		if e.Alert.Fingerprint != wantRelayed {
			t.Errorf("resolved fingerprint = %s, want the shared %s", e.Alert.Fingerprint, wantRelayed)
		}
		if e.Alert.Key() != e.Alert.SourceFingerprint || seenKeys[e.Alert.Key()] {
			t.Errorf("resolved key = %q (seen=%v), want a distinct source fingerprint", e.Alert.Key(), seenKeys[e.Alert.Key()])
		}
		seenKeys[e.Alert.Key()] = true
	}
	if !seenKeys["fp-a"] || !seenKeys["fp-b"] {
		t.Errorf("resolved keys = %v, want fp-a and fp-b: nothing may be lost on resolution", seenKeys)
	}
	// The tracker sorts resolved events by key: fp-a before fp-b.
	if resolved[0].Alert.Key() != "fp-a" || resolved[1].Alert.Key() != "fp-b" {
		t.Errorf("resolved order = %s, %s, want fp-a first (resolved events sort by key)",
			resolved[0].Alert.Key(), resolved[1].Alert.Key())
	}
	waitStatus(t, p, "billing", func(s Status) bool { return s.Firing == 0 })
}

// TestQAUnionAndTrackerKeysAgree pins that the client union over raw alerts
// and the state tracker over decorated alerts agree when labels are
// configured: every distinct alert of the HA union produces exactly one
// event and one tracked entry, none lost and none duplicated, and the union
// winner variant is the one the event carries.
func TestQAUnionAndTrackerKeysAgree(t *testing.T) {
	urlA := newStubAM(t)
	urlB := newStubAM(t)

	plain := func(fp string) alertmanager.Alert {
		a := mkAlert(fp)
		a.Annotations = map[string]string{"summary": "from-url-a"}
		return a
	}
	silencedFromB := func(fp string) alertmanager.Alert {
		a := mkAlert(fp, "sil-1")
		a.Annotations = map[string]string{"summary": "from-url-b"}
		return a
	}
	// url A: fp-1, fp-2, fp-3; url B: a silenced variant of fp-2, fp-3, fp-4.
	urlA.setAlerts(plain("fp-1"), plain("fp-2"), plain("fp-3"))
	urlB.setAlerts(silencedFromB("fp-2"), plain("fp-3"), plain("fp-4"))

	rec := &eventRecorder{}
	target := testTarget("ha", 20*time.Millisecond, urlA.url(), urlB.url())
	cfg := testConfig(state.ModeClassic, 2, target)
	cfg.Labels = map[string]string{"env": "prod"}
	p, err := New(Options{Config: cfg, Events: rec.callback})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	batches := rec.waitBatches(t, 1)
	if len(batches) != 1 {
		t.Fatalf("got %d batches, want exactly one", len(batches))
	}
	events := batches[0].events
	if len(events) != 4 {
		t.Fatalf("events = %+v, want exactly one per union member (4)", events)
	}
	keys := map[string]string{} // key -> summary of the union winner
	for _, e := range events {
		key := e.Alert.Key()
		if _, dup := keys[key]; dup {
			t.Errorf("key %q produced two events: %+v", key, events)
		}
		keys[key] = e.Alert.Annotations["summary"]
		if got := e.Alert.Labels["env"]; got != "prod" {
			t.Errorf("event %s carries env=%q, want the configured prod", key, got)
		}
		if e.Alert.SourceLabels == nil {
			t.Errorf("event %s carries no source labels, want the original set: labels are configured (FR-F3)", key)
		} else if _, leaked := e.Alert.SourceLabels["env"]; leaked {
			t.Errorf("event %s source labels contain the configured env: %v (the source set must stay original)", key, e.Alert.SourceLabels)
		}
		if e.Alert.SourceFingerprint != key {
			t.Errorf("event %s source fingerprint = %q, want the same value (the key is the source fingerprint)", key, e.Alert.SourceFingerprint)
		}
		if wantFp := labels.Fingerprint("ha", e.Alert.Labels); e.Alert.Fingerprint != wantFp {
			t.Errorf("event %s fingerprint = %s, want the relayed %s", key, e.Alert.Fingerprint, wantFp)
		}
	}
	for _, fp := range []string{"fp-1", "fp-2", "fp-3", "fp-4"} {
		if _, ok := keys[fp]; !ok {
			t.Errorf("union member %s is missing from the events: %v", fp, keys)
		}
	}
	// The union must pick the silenced variant of fp-2 even in classic mode.
	if got := keys["fp-2"]; got != "from-url-b" {
		t.Errorf("fp-2 variant = %q, want the silenced variant from url B that wins the union", got)
	}

	// A second identical poll must not duplicate anything: no second batch.
	waitRequests(t, urlA, 2)
	waitRequests(t, urlB, 2)
	time.Sleep(150 * time.Millisecond)
	if got := rec.count(); got != 1 {
		t.Errorf("after an identical second poll %d batches exist, want 1 (no alert duplicated)", got)
	}
	if s := findStatus(t, p, "ha"); s.Firing != 4 {
		t.Errorf("tracked firing = %d, want 4 (no alert lost, none duplicated)", s.Firing)
	}
}

// TestQASuppressedEventCarriesConfiguredLabels completes FR-L5: every event
// of the target carries the final labels - the suppressed event of fork mode
// too. A silenced alert decorated with a global label must relay the final
// label set, the relayed fingerprint and the source fields.
func TestQASuppressedEventCarriesConfiguredLabels(t *testing.T) {
	stub := newStubAM(t)
	stub.setAlerts(mkAlert("fp-1", "sil-1"))
	rec := &eventRecorder{}
	target := testTarget("billing", time.Minute, stub.url())
	cfg := testConfig(state.ModeFork, 2, target)
	cfg.Labels = map[string]string{"env": "prod"}
	p, err := New(Options{Config: cfg, Events: rec.callback})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	batches := rec.waitBatches(t, 1)
	e := batches[0].events[0]
	if e.Status != state.StatusSuppressed {
		t.Fatalf("event status = %q, want suppressed", e.Status)
	}
	wantFinal := map[string]string{"alertname": "HighErrorRate", "instance": "fp-1", "env": "prod"}
	if !maps.Equal(e.Alert.Labels, wantFinal) {
		t.Errorf("labels = %v, want %v", e.Alert.Labels, wantFinal)
	}
	if wantFp := labels.Fingerprint("billing", wantFinal); e.Alert.Fingerprint != wantFp {
		t.Errorf("fingerprint = %s, want the relayed %s", e.Alert.Fingerprint, wantFp)
	}
	if e.Alert.SourceFingerprint != "fp-1" {
		t.Errorf("source fingerprint = %q, want fp-1", e.Alert.SourceFingerprint)
	}
	if e.Alert.Key() != "fp-1" {
		t.Errorf("key = %q, want the source fingerprint fp-1", e.Alert.Key())
	}
	if len(e.Alert.Status.SilencedBy) != 1 || e.Alert.Status.SilencedBy[0] != "sil-1" {
		t.Errorf("silencedBy = %v, want sil-1 kept on the decorated alert", e.Alert.Status.SilencedBy)
	}
}
