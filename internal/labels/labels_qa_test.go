// QA tests complementing merge_test.go and fingerprint_test.go: the relayed
// fingerprint recomputed independently with crypto/sha256 over the documented
// bytes, the silence of the equal-value case, the per-merger independence of
// the conflict warnings, determinism for configured names outside the config
// grammar, the mechanical override of names Keep relies on, and the scale
// budget of ApplyBatch at the top of the operating range (5000 alerts).
package labels

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"maps"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/alertmanager"
)

// documentedFingerprint computes the relayed fingerprint the way the
// specification defines it, WITHOUT calling Fingerprint: SHA-256 over the
// target name and the sorted name=value pairs, every piece joined with the
// single byte 0xFF. It is the independent oracle of the QA checks.
func documentedFingerprint(target string, labels map[string]string) string {
	pairs := make([]string, 0, len(labels))
	for name, value := range labels {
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

// TestQARelayedFingerprintMatchesIndependentSHA256 pins FR-L4 against an
// oracle computed in this test with crypto/sha256 (not with the function
// under test): the merger output for the override and the absent-label cases
// equals the documented byte format, and the pinned vector literal of
// fingerprint_test.go agrees with the same oracle. The keep policy and the
// equal-value case must keep the Alertmanager fingerprint instead.
func TestQARelayedFingerprintMatchesIndependentSHA256(t *testing.T) {
	t.Parallel()

	// The pinned "billing" vector of TestFingerprintPinnedVectors must equal
	// the independent computation: the Python hashlib anchor and the
	// in-test oracle agree.
	pinned := documentedFingerprint("billing", map[string]string{"alertname": "DiskFull", "team": "ops"})
	if pinned != "858ec5b4648a2bd5541e73dee47b72a306be1e7e28fc65d200e5d6da98da8211" {
		t.Fatalf("the documented byte format hashes to %s, not to the pinned vector: the oracle and the anchor disagree", pinned)
	}

	t.Run("override recomputes over the final set", func(t *testing.T) {
		t.Parallel()
		m := newTestMerger(t, Config{Labels: map[string]string{"team": "cfg-team", "env": "prod"}}, nil)
		out := m.Apply("billing", testAlert("fp-1", map[string]string{"alertname": "A", "team": "am-team"}))
		want := documentedFingerprint("billing", map[string]string{"alertname": "A", "team": "cfg-team", "env": "prod"})
		if out.Fingerprint != want {
			t.Errorf("relayed fingerprint = %s, want the independently computed %s", out.Fingerprint, want)
		}
	})

	t.Run("absent labels recompute over the final set", func(t *testing.T) {
		t.Parallel()
		m := newTestMerger(t, Config{Labels: map[string]string{"env": "prod"}}, nil)
		out := m.Apply("billing", testAlert("fp-1", map[string]string{"alertname": "A"}))
		want := documentedFingerprint("billing", map[string]string{"alertname": "A", "env": "prod"})
		if out.Fingerprint != want {
			t.Errorf("relayed fingerprint = %s, want the independently computed %s", out.Fingerprint, want)
		}
	})

	t.Run("keep and equal value keep the alertmanager fingerprint", func(t *testing.T) {
		t.Parallel()
		keep := newTestMerger(t, Config{Labels: map[string]string{"team": "cfg-team"}, Conflict: ConflictKeep}, nil)
		out := keep.Apply("other", testAlert("fp-1", map[string]string{"alertname": "A", "team": "am-team"}))
		if out.Fingerprint != "fp-1" {
			t.Errorf("keep fingerprint = %s, want the alertmanager fp-1: the final set equals the original", out.Fingerprint)
		}
		equal := newTestMerger(t, Config{Labels: map[string]string{"team": "am-team"}}, nil)
		out = equal.Apply("other", testAlert("fp-1", map[string]string{"alertname": "A", "team": "am-team"}))
		if out.Fingerprint != "fp-1" {
			t.Errorf("equal-value fingerprint = %s, want the alertmanager fp-1: nothing changed", out.Fingerprint)
		}
	})
}

// TestQAEqualValueLogsNothing pins the quiet path of FR-L2: an alert already
// carrying the configured value is not a conflict, so even a debug-level
// handler receives no line, the fingerprint stays the Alertmanager one and
// the source fields are still set (FR-F3).
func TestQAEqualValueLogsNothing(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	m := newTestMerger(t, Config{Labels: map[string]string{"team": "ops"}},
		slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))

	out := m.ApplyBatch("billing", []alertmanager.Alert{
		testAlert("fp-1", map[string]string{"alertname": "A", "team": "ops"}),
	})
	if text := buf.String(); text != "" {
		t.Errorf("an equal-value poll logged %q, want nothing", text)
	}
	if len(out) != 1 || out[0].Fingerprint != "fp-1" {
		t.Fatalf("batch = %+v, want one alert keeping the alertmanager fingerprint", out)
	}
	if out[0].SourceFingerprint != "fp-1" || !maps.Equal(out[0].SourceLabels, map[string]string{"alertname": "A", "team": "ops"}) {
		t.Errorf("source fields = %v / %q, want the original values set even without a change",
			out[0].SourceLabels, out[0].SourceFingerprint)
	}
}

// TestQAEachMergerWarnsIndependently pins the scope of the WARN-once
// bookkeeping: it lives in the merger, so two mergers (two targets) warn
// once each for the same label name, not once for both. A second merger must
// never inherit the silence of the first one.
func TestQAEachMergerWarnsIndependently(t *testing.T) {
	t.Parallel()

	var first, second bytes.Buffer
	debug := &slog.HandlerOptions{Level: slog.LevelDebug}
	billing := newTestMerger(t, Config{Labels: map[string]string{"team": "cfg-team"}},
		slog.New(slog.NewTextHandler(&first, debug)))
	other := newTestMerger(t, Config{Labels: map[string]string{"team": "cfg-team"}},
		slog.New(slog.NewTextHandler(&second, debug)))

	batch := []alertmanager.Alert{testAlert("fp-1", map[string]string{"alertname": "A", "team": "am-secret"})}
	_ = billing.ApplyBatch("billing", batch)
	_ = other.ApplyBatch("other", batch)

	for _, tc := range []struct{ name, text, target string }{
		{name: "billing", text: first.String(), target: "billing"},
		{name: "other", text: second.String(), target: "other"},
	} {
		if got := strings.Count(tc.text, "level=WARN"); got != 1 {
			t.Errorf("%s rendered %d WARN lines, want exactly one: %s", tc.name, got, tc.text)
		}
		if !strings.Contains(tc.text, "target="+tc.target) {
			t.Errorf("%s log line does not name its own target: %s", tc.name, tc.text)
		}
	}

	// Both mergers drop to DEBUG on their next poll, independently.
	first.Reset()
	second.Reset()
	_ = billing.ApplyBatch("billing", batch)
	_ = other.ApplyBatch("other", batch)
	if text := first.String(); strings.Count(text, "level=DEBUG") != 1 || strings.Contains(text, "level=WARN") {
		t.Errorf("billing second poll = %q, want exactly one DEBUG line", text)
	}
	if text := second.String(); strings.Count(text, "level=DEBUG") != 1 || strings.Contains(text, "level=WARN") {
		t.Errorf("other second poll = %q, want exactly one DEBUG line", text)
	}
}

// TestQASpecialCharacterConfiguredNames pins the behavior the config layer
// allows nobody to reach but the Merger must still survive: configured names
// with spaces, an equals sign and non-ASCII runes (config validation rejects
// them; NewMerger accepts any map). The output must stay deterministic: the
// same final set in different map insertion orders decorates to the same
// labels and the same fingerprint, and reapplying changes nothing.
func TestQASpecialCharacterConfiguredNames(t *testing.T) {
	t.Parallel()

	cfg := func() Config {
		return Config{Labels: map[string]string{
			"my label": "v 1",
			"a=b":      "x=y",
			"команда":  "ops",
		}}
	}
	m := newTestMerger(t, cfg(), nil)

	// Two alerts with equal label sets built in different insertion orders.
	first := testAlert("fp-1", map[string]string{"alertname": "A", "z": "1"})
	second := testAlert("fp-2", map[string]string{"z": "1", "alertname": "A"})

	outFirst := m.Apply("sp-target", first)
	outSecond := m.Apply("sp-target", second)
	if !maps.Equal(outFirst.Labels, outSecond.Labels) {
		t.Errorf("insertion order changed the final labels: %v vs %v", outFirst.Labels, outSecond.Labels)
	}
	if outFirst.Fingerprint != outSecond.Fingerprint {
		t.Errorf("insertion order changed the fingerprint: %s vs %s", outFirst.Fingerprint, outSecond.Fingerprint)
	}
	for name, value := range cfg().Labels {
		if got := outFirst.Labels[name]; got != value {
			t.Errorf("configured name %q carried %q, want %q: the special name was not applied", name, got, value)
		}
	}
	if want := documentedFingerprint("sp-target", outFirst.Labels); outFirst.Fingerprint != want {
		t.Errorf("relayed fingerprint = %s, want the independently computed %s", outFirst.Fingerprint, want)
	}

	// Reapplying the same input is stable (no accumulation through the
	// merger state).
	again := m.Apply("sp-target", first)
	if !maps.Equal(again.Labels, outFirst.Labels) || again.Fingerprint != outFirst.Fingerprint {
		t.Errorf("reapplication changed the result: %v / %s", again.Labels, again.Fingerprint)
	}
}

// TestQAReliedOnFieldNamesOverrideMechanics pins the mechanical behavior
// when a target configures labels named like the fields Keep relies on
// (alertname, severity, environment, service): override replaces the
// Alertmanager values name by name, adds the absent ones, recomputes the
// fingerprint over the resulting set and keeps the source fields. The
// Keep-side semantics are out of scope here; only the mechanics are pinned.
func TestQAReliedOnFieldNamesOverrideMechanics(t *testing.T) {
	t.Parallel()

	m := newTestMerger(t, Config{Labels: map[string]string{
		"alertname":   "cfg-alertname",
		"severity":    "critical",
		"environment": "prod",
		"service":     "billing",
	}}, nil)
	original := map[string]string{
		"alertname":   "HighErrorRate",
		"severity":    "warning",
		"environment": "staging",
		"instance":    "web-1",
	}
	out := m.Apply("billing", testAlert("fp-1", original))

	want := map[string]string{
		"alertname":   "cfg-alertname",
		"severity":    "critical",
		"environment": "prod",
		"service":     "billing",
		"instance":    "web-1",
	}
	if !maps.Equal(out.Labels, want) {
		t.Errorf("final labels = %v, want %v", out.Labels, want)
	}
	if out.Fingerprint != documentedFingerprint("billing", want) {
		t.Errorf("fingerprint = %s, want a recomputation over the overridden set", out.Fingerprint)
	}
	if out.SourceFingerprint != "fp-1" || !maps.Equal(out.SourceLabels, original) {
		t.Errorf("source fields = %v / %q, want the untouched original", out.SourceLabels, out.SourceFingerprint)
	}
}

// TestQAApplyBatch5000ThreeLabelsScale pins the scale budget of FR-L* at the
// top of the operating range: one ApplyBatch over 5000 alerts with three
// configured labels (one of them conflicting on every alert) must finish far
// below one poll interval, allocate a bounded amount of memory, aggregate the
// 5000 conflicts of one name into exactly ONE log line, and leave the input
// slice untouched. The ceilings are deliberately generous; the numbers go to
// the log for the QA record. The test stays serial: AllocsPerRun needs
// GOMAXPROCS 1 and the timing numbers must not fight other tests.
func TestQAApplyBatch5000ThreeLabelsScale(t *testing.T) {
	const count = 5000
	alerts := make([]alertmanager.Alert, 0, count)
	for i := 0; i < count; i++ {
		alerts = append(alerts, testAlert(fmt.Sprintf("fp-%04d", i),
			map[string]string{"alertname": "HighErrorRate", "instance": fmt.Sprintf("web-%04d", i), "team": "ops"}))
	}

	var buf bytes.Buffer
	m := newTestMerger(t, Config{Labels: map[string]string{
		"env":  "prod",
		"zone": "z1",
		"team": "cfg-team", // conflicts with team=ops on every alert
	}}, slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))

	start := time.Now()
	out := m.ApplyBatch("billing", alerts)
	elapsed := time.Since(start)
	if len(out) != count {
		t.Fatalf("ApplyBatch returned %d alerts, want %d", len(out), count)
	}
	const ceiling = 5 * time.Second
	if elapsed > ceiling {
		t.Errorf("ApplyBatch over %d alerts took %s, want under %s", count, elapsed, ceiling)
	}

	// The input slice stays untouched.
	if !maps.Equal(alerts[0].Labels, map[string]string{"alertname": "HighErrorRate", "instance": "web-0000", "team": "ops"}) {
		t.Errorf("the input alert was mutated: %v", alerts[0].Labels)
	}
	if out[0].SourceLabels == nil || out[0].SourceLabels["team"] != "ops" {
		t.Errorf("SourceLabels = %v, want the original map", out[0].SourceLabels)
	}
	if want := documentedFingerprint("billing", map[string]string{
		"alertname": "HighErrorRate", "instance": "web-0000", "team": "cfg-team", "env": "prod", "zone": "z1",
	}); out[0].Fingerprint != want {
		t.Errorf("fingerprint = %s, want the independently computed %s", out[0].Fingerprint, want)
	}

	// 5000 conflicting alerts on one name aggregate into exactly one line.
	if got := strings.Count(buf.String(), conflictMessage); got != 1 {
		t.Errorf("%d conflict lines for %d conflicting alerts, want one aggregated line: %s",
			got, count, buf.String())
	}

	allocs := testing.AllocsPerRun(3, func() { _ = m.ApplyBatch("billing", alerts) })
	const allocCeiling = 20 * count // about a handful per alert; a storm fails this
	if allocs > allocCeiling {
		t.Errorf("ApplyBatch over %d alerts allocated %.0f objects, want under %d", count, allocs, allocCeiling)
	}
	t.Logf("ApplyBatch over %d alerts with 3 configured labels: %s (ceiling %s), %.0f allocations per batch (ceiling %d)",
		count, elapsed, ceiling, allocs, allocCeiling)
}

// TestQAZeroConfigBatch5000CostsNothing pins the scale promise for a target
// without configured labels at 5000 alerts: ApplyBatch returns the input
// slice as is and allocates zero objects, so the target pays nothing per
// poll (no per-alert work at all).
func TestQAZeroConfigBatch5000CostsNothing(t *testing.T) {
	const count = 5000
	alerts := make([]alertmanager.Alert, 0, count)
	for i := 0; i < count; i++ {
		alerts = append(alerts, testAlert(fmt.Sprintf("fp-%04d", i),
			map[string]string{"alertname": "HighErrorRate", "instance": fmt.Sprintf("web-%04d", i)}))
	}

	m := newTestMerger(t, Config{}, nil)
	got := m.ApplyBatch("billing", alerts)
	if len(got) != count || &got[0] != &alerts[0] {
		t.Fatal("ApplyBatch copied the input slice: the zero-config path must return it as is")
	}

	allocs := testing.AllocsPerRun(20, func() { _ = m.ApplyBatch("billing", alerts) })
	if allocs != 0 {
		t.Fatalf("the zero-config ApplyBatch over %d alerts allocated %.0f objects per run, want 0", count, allocs)
	}
}
