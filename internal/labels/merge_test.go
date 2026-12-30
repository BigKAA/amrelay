// Tests for the labels merger: policy semantics (override, keep, equal,
// absent), the source fields, the fingerprint recomputation, input
// immutability, the aggregated conflict logging (WARN once, DEBUG after,
// JSON and text handlers) and the zero-config hot path.
package labels

import (
	"bytes"
	"log/slog"
	"maps"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/BigKAA/amrelay/internal/alertmanager"
)

// newTestMerger builds a merger and fails the test on an invalid config.
func newTestMerger(t testing.TB, cfg Config, logger *slog.Logger) *Merger {
	t.Helper()
	m, err := NewMerger(cfg, logger)
	if err != nil {
		t.Fatalf("NewMerger(%+v): %v", cfg, err)
	}
	return m
}

// testAlert builds one alert with fresh maps and the given fingerprint.
func testAlert(fingerprint string, labels map[string]string) alertmanager.Alert {
	return alertmanager.Alert{
		Labels:      labels,
		Annotations: map[string]string{"summary": "summary"},
		Fingerprint: fingerprint,
	}
}

// TestApplyAddsAbsentLabels pins the base case: every configured name the
// alert does not carry is added, the fingerprint is recomputed over the
// final set, and the source fields carry the untouched original.
func TestApplyAddsAbsentLabels(t *testing.T) {
	t.Parallel()

	m := newTestMerger(t, Config{Labels: map[string]string{"env": "prod", "team": "ops"}}, nil)
	original := map[string]string{"alertname": "DiskFull"}
	out := m.Apply("billing", testAlert("fp-1", original))

	want := map[string]string{"alertname": "DiskFull", "env": "prod", "team": "ops"}
	if !maps.Equal(out.Labels, want) {
		t.Errorf("final labels = %v, want %v", out.Labels, want)
	}
	if !maps.Equal(out.SourceLabels, original) {
		t.Errorf("SourceLabels = %v, want the original %v", out.SourceLabels, original)
	}
	if out.SourceFingerprint != "fp-1" {
		t.Errorf("SourceFingerprint = %q, want fp-1", out.SourceFingerprint)
	}
	if want := Fingerprint("billing", want); out.Fingerprint != want {
		t.Errorf("Fingerprint = %s, want the relayed %s over the final set", out.Fingerprint, want)
	}
}

// TestApplyConflictPolicies walks the four conflict situations: absent label
// (added, no conflict), equal value (nothing happens, no conflict), and a
// different value under override and under keep.
func TestApplyConflictPolicies(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name        string
		conflict    string
		wantFinal   map[string]string
		wantAMFP    bool // the Alertmanager fingerprint must survive
		wantRelayed bool // the fingerprint must be recomputed
	}{
		{
			name:     "override replaces the alertmanager value",
			conflict: ConflictOverride,
			wantFinal: map[string]string{
				"alertname": "A",
				"team":      "ops",
			},
			wantRelayed: true,
		},
		{
			name:     "keep preserves the alertmanager value",
			conflict: ConflictKeep,
			wantFinal: map[string]string{
				"alertname": "A",
				"team":      "billing",
			},
			wantAMFP: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m := newTestMerger(t, Config{Labels: map[string]string{"team": "ops"}, Conflict: tc.conflict}, nil)
			out := m.Apply("billing", testAlert("fp-1", map[string]string{"alertname": "A", "team": "billing"}))

			if !maps.Equal(out.Labels, tc.wantFinal) {
				t.Errorf("final labels = %v, want %v", out.Labels, tc.wantFinal)
			}
			if !maps.Equal(out.SourceLabels, map[string]string{"alertname": "A", "team": "billing"}) {
				t.Errorf("SourceLabels = %v, want the original alertmanager labels", out.SourceLabels)
			}
			if out.SourceFingerprint != "fp-1" {
				t.Errorf("SourceFingerprint = %q, want fp-1", out.SourceFingerprint)
			}
			if tc.wantAMFP && out.Fingerprint != "fp-1" {
				t.Errorf("Fingerprint = %s, want the alertmanager value: the final set equals the original", out.Fingerprint)
			}
			if tc.wantRelayed {
				if want := Fingerprint("billing", tc.wantFinal); out.Fingerprint != want {
					t.Errorf("Fingerprint = %s, want the relayed %s", out.Fingerprint, want)
				}
			}
		})
	}

	t.Run("equal value is no conflict", func(t *testing.T) {
		t.Parallel()
		m := newTestMerger(t, Config{Labels: map[string]string{"team": "ops"}}, nil)
		out := m.Apply("billing", testAlert("fp-1", map[string]string{"alertname": "A", "team": "ops"}))
		if !maps.Equal(out.Labels, map[string]string{"alertname": "A", "team": "ops"}) {
			t.Errorf("final labels = %v, want the input set unchanged", out.Labels)
		}
		if out.Fingerprint != "fp-1" {
			t.Errorf("Fingerprint = %s, want the alertmanager value: nothing changed", out.Fingerprint)
		}
		if out.SourceFingerprint != "fp-1" || !maps.Equal(out.SourceLabels, map[string]string{"alertname": "A", "team": "ops"}) {
			t.Errorf("source fields = %v / %q, want the original values even when nothing changed", out.SourceLabels, out.SourceFingerprint)
		}
	})
}

// TestApplyNilLabels pins the nil map handling: the nil original is treated
// as empty, the configured labels are added, and SourceLabels stays nil.
func TestApplyNilLabels(t *testing.T) {
	t.Parallel()

	m := newTestMerger(t, Config{Labels: map[string]string{"env": "prod"}}, nil)
	in := alertmanager.Alert{Fingerprint: "fp-1"}
	out := m.Apply("billing", in)

	if !maps.Equal(out.Labels, map[string]string{"env": "prod"}) {
		t.Errorf("final labels = %v, want only the configured label", out.Labels)
	}
	// A nil original must surface as a non-nil empty map: the fork DTO
	// builder falls back to the final labels on nil and would leak the
	// configured labels into sourceLabels.
	if out.SourceLabels == nil {
		t.Fatalf("SourceLabels = nil, want a non-nil empty map")
	}
	if len(out.SourceLabels) != 0 {
		t.Errorf("SourceLabels = %v, want empty: the original map was nil", out.SourceLabels)
	}
	if reflect.ValueOf(out.SourceLabels).Pointer() == reflect.ValueOf(out.Labels).Pointer() {
		t.Error("SourceLabels aliases the final labels map")
	}
	if out.SourceFingerprint != "fp-1" {
		t.Errorf("SourceFingerprint = %q, want fp-1", out.SourceFingerprint)
	}
	if want := Fingerprint("billing", map[string]string{"env": "prod"}); out.Fingerprint != want {
		t.Errorf("Fingerprint = %s, want the relayed %s", out.Fingerprint, want)
	}
	// The nil-label input alert value stays untouched.
	if in.Labels != nil || in.SourceLabels != nil {
		t.Errorf("the input alert value was mutated: %+v", in)
	}
}

// TestApplyDoesNotMutateInput pins the immutability contract: the input map
// and the input alert value are untouched, the returned Labels map is fresh
// (it does not alias the input), and repeated applications do not accumulate.
func TestApplyDoesNotMutateInput(t *testing.T) {
	t.Parallel()

	m := newTestMerger(t, Config{Labels: map[string]string{"team": "ops", "env": "prod"}}, nil)
	original := map[string]string{"alertname": "A", "team": "billing"}
	a := testAlert("fp-1", original)

	out := m.Apply("billing", a)

	if !maps.Equal(original, map[string]string{"alertname": "A", "team": "billing"}) {
		t.Errorf("the input label map was mutated: %v", original)
	}
	if !maps.Equal(a.Labels, map[string]string{"alertname": "A", "team": "billing"}) {
		t.Errorf("the input alert's labels were mutated: %v", a.Labels)
	}
	if a.Fingerprint != "fp-1" || a.SourceLabels != nil || a.SourceFingerprint != "" {
		t.Errorf("the input alert value was mutated: %+v", a)
	}
	if reflect.ValueOf(out.Labels).Pointer() == reflect.ValueOf(original).Pointer() {
		t.Error("the returned Labels map aliases the input map")
	}
	if reflect.ValueOf(out.SourceLabels).Pointer() != reflect.ValueOf(original).Pointer() {
		t.Error("SourceLabels must carry the untouched original map")
	}

	// Mutating the returned map must not reach the input.
	out.Labels["team"] = "mutated"
	if original["team"] != "billing" {
		t.Errorf("mutating the returned map changed the input: %v", original)
	}

	// Applying twice must not accumulate: the result depends on the input,
	// not on the previous output.
	again := m.Apply("billing", a)
	if !maps.Equal(again.Labels, map[string]string{"alertname": "A", "team": "ops", "env": "prod"}) {
		t.Errorf("second application labels = %v, want the same final set as the first", again.Labels)
	}
	if again.SourceLabels == nil || again.SourceLabels["team"] != "billing" {
		t.Errorf("second application SourceLabels = %v, want the original", again.SourceLabels)
	}
}

// TestMergersAreIsolatedPerTarget pins that one merger never applies the
// labels of another target: each merger works only on its own configured
// set (the poller builds one merger per target).
func TestMergersAreIsolatedPerTarget(t *testing.T) {
	t.Parallel()

	billing := newTestMerger(t, Config{Labels: map[string]string{"env": "billing-env", "team": "billing-team"}}, nil)
	other := newTestMerger(t, Config{Labels: map[string]string{"env": "other-env"}}, nil)

	alert := testAlert("fp-1", map[string]string{"alertname": "A"})
	outBilling := billing.Apply("billing", alert)
	outOther := other.Apply("other", alert)

	if !maps.Equal(outBilling.Labels, map[string]string{"alertname": "A", "env": "billing-env", "team": "billing-team"}) {
		t.Errorf("billing labels = %v, want the billing set only", outBilling.Labels)
	}
	if !maps.Equal(outOther.Labels, map[string]string{"alertname": "A", "env": "other-env"}) {
		t.Errorf("other labels = %v, want the other set only", outOther.Labels)
	}
	if _, leak := outOther.Labels["team"]; leak {
		t.Errorf("the label of another target leaked: %v", outOther.Labels)
	}
}

// TestNewMergerValidation covers the constructor: an unknown policy is an
// error (also with no labels at all), an empty policy defaults to override.
func TestNewMergerValidation(t *testing.T) {
	t.Parallel()

	if _, err := NewMerger(Config{Conflict: "replace"}, nil); err == nil || !strings.Contains(err.Error(), `unknown conflict policy "replace"`) {
		t.Fatalf("unknown policy error = %v, want it to name the policy", err)
	}
	if _, err := NewMerger(Config{Conflict: "Override"}, nil); err == nil {
		t.Fatal("the policy comparison is case sensitive: \"Override\" must be rejected")
	}
	if _, err := NewMerger(Config{Conflict: "keep", Labels: nil}, nil); err != nil {
		t.Fatalf("keep without labels: %v", err)
	}

	m := newTestMerger(t, Config{Labels: map[string]string{"a": "1"}}, nil)
	if m.conflict != ConflictOverride {
		t.Errorf("empty policy = %q, want the default %q", m.conflict, ConflictOverride)
	}
}

// TestConfigured pins the hot-path switch: no labels means not configured.
func TestConfigured(t *testing.T) {
	t.Parallel()

	empty := newTestMerger(t, Config{}, nil)
	if empty.Configured() {
		t.Error("a merger without labels must not be configured")
	}
	filled := newTestMerger(t, Config{Labels: map[string]string{"a": "1"}}, nil)
	if !filled.Configured() {
		t.Error("a merger with labels must be configured")
	}
}

// TestApplyBatchZeroConfigCostsNothing pins the zero-config path: the input
// slice comes back as is and neither ApplyBatch nor Apply allocates. The
// test stays serial: AllocsPerRun needs GOMAXPROCS 1.
func TestApplyBatchZeroConfigCostsNothing(t *testing.T) {
	m := newTestMerger(t, Config{}, nil)
	if m.Configured() {
		t.Fatal("the merger must not be configured")
	}
	alerts := []alertmanager.Alert{
		testAlert("fp-1", map[string]string{"alertname": "A"}),
		testAlert("fp-2", map[string]string{"alertname": "B"}),
	}

	got := m.ApplyBatch("billing", alerts)
	if len(got) != 2 {
		t.Fatalf("ApplyBatch returned %d alerts, want the input slice", len(got))
	}
	if &got[0] != &alerts[0] {
		t.Fatal("ApplyBatch copied the input slice: the zero-config path must return it as is")
	}
	out := m.Apply("billing", alerts[0])
	if out.Fingerprint != "fp-1" || out.SourceLabels != nil || out.SourceFingerprint != "" {
		t.Errorf("Apply without configured labels changed the alert: %+v", out)
	}
	if reflect.ValueOf(out.Labels).Pointer() != reflect.ValueOf(alerts[0].Labels).Pointer() {
		t.Error("Apply without configured labels must not copy the label map")
	}

	allocs := testing.AllocsPerRun(100, func() {
		_ = m.ApplyBatch("billing", alerts)
		_ = m.Apply("billing", alerts[0])
	})
	if allocs != 0 {
		t.Fatalf("the zero-config path allocated %.0f objects per run, want 0", allocs)
	}
}

// logCase describes one log rendering: the logger builder, and the exact
// level markers the rendering uses.
type logCase struct {
	name  string
	build func(buf *bytes.Buffer) *slog.Logger
	warn  string
	debug string
}

// logCases covers the JSON and the text handler: both must render the same
// facts.
func logCases() []logCase {
	debugLevel := &slog.HandlerOptions{Level: slog.LevelDebug}
	return []logCase{
		{
			name:  "json",
			build: func(buf *bytes.Buffer) *slog.Logger { return slog.New(slog.NewJSONHandler(buf, debugLevel)) },
			warn:  `"level":"WARN"`,
			debug: `"level":"DEBUG"`,
		},
		{
			name:  "text",
			build: func(buf *bytes.Buffer) *slog.Logger { return slog.New(slog.NewTextHandler(buf, debugLevel)) },
			warn:  "level=WARN",
			debug: "level=DEBUG",
		},
	}
}

const conflictMessage = "configured label conflicts with the alertmanager label"

// TestApplyBatchConflictLogging pins the aggregated conflict logging: one
// line per conflicting label name per poll, WARN the first time a name
// conflicts for this merger and DEBUG afterwards, the count of conflicting
// alerts as an attribute, the conflicting names in sorted order, and never
// a label value of the Alertmanager alert.
func TestApplyBatchConflictLogging(t *testing.T) {
	for _, lc := range logCases() {
		t.Run(lc.name, func(t *testing.T) {
			t.Parallel()

			var buf bytes.Buffer
			m := newTestMerger(t, Config{
				Labels: map[string]string{"team": "cfg-team", "zone": "cfg-zone"},
			}, lc.build(&buf))

			// a1 conflicts on team, a2 conflicts on zone; every conflict value
			// is distinctive so the test can prove no value is logged.
			batch := []alertmanager.Alert{
				testAlert("fp-1", map[string]string{"alertname": "A", "team": "am-secret-team", "zone": "cfg-zone"}),
				testAlert("fp-2", map[string]string{"alertname": "B", "team": "cfg-team", "zone": "am-secret-zone"}),
			}

			out := m.ApplyBatch("billing", batch)
			if len(out) != 2 {
				t.Fatalf("ApplyBatch returned %d alerts, want 2", len(out))
			}
			first := buf.String()
			assertConflictsLogged(t, first, lc, 2, lc.warn, "team", "zone")

			// The second poll with the same conflicts logs at DEBUG only.
			buf.Reset()
			_ = m.ApplyBatch("billing", batch)
			assertConflictsLogged(t, buf.String(), lc, 2, lc.debug, "team", "zone")

			// A later poll without conflicts logs nothing.
			buf.Reset()
			_ = m.ApplyBatch("billing", []alertmanager.Alert{
				testAlert("fp-3", map[string]string{"alertname": "C", "team": "cfg-team", "zone": "cfg-zone"}),
			})
			if text := buf.String(); strings.Contains(text, conflictMessage) {
				t.Errorf("a poll without conflicts logged %q", text)
			}
		})
	}
}

// assertConflictsLogged checks one rendered poll: exactly one line per
// conflicting name, in sorted order, with the given level marker and the
// alert count, and never a label value.
func assertConflictsLogged(t *testing.T, text string, lc logCase, count int, level, firstName, secondName string) {
	t.Helper()

	if got := strings.Count(text, conflictMessage); got != count {
		t.Fatalf("rendered %d conflict lines, want %d: %s", got, count, text)
	}
	if got := strings.Count(text, level); got != count {
		t.Fatalf("rendered %d %s lines, want %d: %s", got, level, count, text)
	}
	otherLevel := lc.debug
	if level == lc.debug {
		otherLevel = lc.warn
	}
	if strings.Contains(text, otherLevel) {
		t.Fatalf("the wrong level was used (%s present, want only %s): %s", otherLevel, level, text)
	}
	firstAttr, secondAttr := attrText(lc, "label", firstName), attrText(lc, "label", secondName)
	if !strings.Contains(text, firstAttr) || !strings.Contains(text, secondAttr) {
		t.Errorf("the log lines do not name both conflicting labels: %s", text)
	}
	if strings.Index(text, firstAttr) > strings.Index(text, secondAttr) {
		t.Errorf("conflicting names are not logged in sorted order: %s", text)
	}
	if !strings.Contains(text, attrText(lc, "target", "billing")) {
		t.Errorf("the log line does not name the target: %s", text)
	}
	if !strings.Contains(text, attrText(lc, "policy", ConflictOverride)) {
		t.Errorf("the log line does not carry the policy: %s", text)
	}
	if !strings.Contains(text, attrCount(lc, "alerts", 1)) {
		t.Errorf("the log line does not carry the conflict count: %s", text)
	}
	for _, secret := range []string{"am-secret-team", "am-secret-zone"} {
		if strings.Contains(text, secret) {
			t.Errorf("the log line leaks the alertmanager label value %q: %s", secret, text)
		}
	}
}

// attrText renders one string attribute for the handler under test.
func attrText(lc logCase, name, value string) string {
	if lc.name == "json" {
		return "\"" + name + "\":\"" + value + "\""
	}
	return name + "=" + value
}

// attrCount renders one integer attribute for the handler under test.
func attrCount(lc logCase, name string, value int) string {
	if lc.name == "json" {
		return "\"" + name + "\":" + strconv.Itoa(value)
	}
	return name + "=" + strconv.Itoa(value)
}

// TestApplyBatchAggregatedCounts pins the aggregation over a mixed poll:
// three alerts, only one of them conflicting on the name, produce exactly
// one WARN line with the count 1.
func TestApplyBatchAggregatedCounts(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	m := newTestMerger(t, Config{Labels: map[string]string{"team": "cfg-team"}}, slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))

	_ = m.ApplyBatch("billing", []alertmanager.Alert{
		testAlert("fp-1", map[string]string{"alertname": "A", "team": "am-secret"}),
		testAlert("fp-2", map[string]string{"alertname": "B", "team": "cfg-team"}),
		testAlert("fp-3", map[string]string{"alertname": "C"}),
	})

	text := buf.String()
	if got := strings.Count(text, conflictMessage); got != 1 {
		t.Fatalf("rendered %d conflict lines, want 1: %s", got, text)
	}
	if !strings.Contains(text, "alerts=1") {
		t.Errorf("the conflict count is not 1: %s", text)
	}
	if strings.Contains(text, "am-secret") {
		t.Errorf("the log line leaks the alertmanager label value: %s", text)
	}
}
