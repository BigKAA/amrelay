// Tests for the classic payload builder: the rendered JSON must repeat the
// Alertmanager webhook message Keep expects (FR-C2), be deterministic and
// never carry null labels or annotations.
package dispatcher

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/state"
)

// detectedAt is the poll time used across the payload tests.
var detectedAt = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// firingEvent builds a firing event with a full alert payload.
func firingEvent() state.Event {
	return state.Event{
		Status: state.StatusFiring,
		Alert: alertmanager.Alert{
			Labels: map[string]string{
				"alertname": "HighCPU",
				// environment stands for the labels configured on the target:
				// the merger added them before the state machine saw the alert.
				"environment": "prod",
				"instance":    "web-1",
				"severity":    "critical",
			},
			Annotations:  map[string]string{"summary": "cpu above 90%", "runbook": "https://runbooks.example/cpu"},
			StartsAt:     time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC),
			GeneratorURL: "http://am.example:9093/graph?g0.expr=cpu",
			Fingerprint:  "relayed-fp-1",
		},
		DetectedAt: detectedAt,
	}
}

// resolvedEvent builds a resolved event the way the tracker emits it: the
// last known alert with EndsAt set to the detection time.
func resolvedEvent() state.Event {
	alert := firingEvent().Alert
	alert.EndsAt = detectedAt
	return state.Event{Status: state.StatusResolved, Alert: alert, DetectedAt: detectedAt}
}

// wantAlertJSON is the exact expected rendering of firingEvent().
const wantAlertJSON = `{"status":"firing",` +
	`"labels":{"alertname":"HighCPU","environment":"prod","instance":"web-1","severity":"critical"},` +
	`"annotations":{"runbook":"https://runbooks.example/cpu","summary":"cpu above 90%"},` +
	`"startsAt":"2026-01-01T12:00:00Z",` +
	`"generatorURL":"http://am.example:9093/graph?g0.expr=cpu",` +
	`"fingerprint":"relayed-fp-1"}`

// TestBuildClassicFiringBatch pins the exact JSON of one firing event: field
// order, zero endsAt omitted, the alert fields Keep reads.
func TestBuildClassicFiringBatch(t *testing.T) {
	t.Parallel()
	body, err := BuildClassic([]state.Event{firingEvent()})
	if err != nil {
		t.Fatalf("BuildClassic: %v", err)
	}
	want := `{"version":"4","status":"firing","alerts":[` + wantAlertJSON + `]}`
	if string(body) != want {
		t.Errorf("payload =\n%s\nwant\n%s", body, want)
	}
}

// TestBuildClassicResolvedBatch pins the exact JSON of one resolved event:
// endsAt carries the detection time and the top-level status is resolved.
func TestBuildClassicResolvedBatch(t *testing.T) {
	t.Parallel()
	body, err := BuildClassic([]state.Event{resolvedEvent()})
	if err != nil {
		t.Fatalf("BuildClassic: %v", err)
	}
	want := `{"version":"4","status":"resolved","alerts":[{"status":"resolved",` +
		`"labels":{"alertname":"HighCPU","environment":"prod","instance":"web-1","severity":"critical"},` +
		`"annotations":{"runbook":"https://runbooks.example/cpu","summary":"cpu above 90%"},` +
		`"startsAt":"2026-01-01T12:00:00Z","endsAt":"2026-01-02T03:04:05Z",` +
		`"generatorURL":"http://am.example:9093/graph?g0.expr=cpu",` +
		`"fingerprint":"relayed-fp-1"}]}`
	if string(body) != want {
		t.Errorf("payload =\n%s\nwant\n%s", body, want)
	}
}

// TestBuildClassicTopLevelStatus checks the top-level status rule: firing
// when at least one alert is firing, resolved only when every alert is.
func TestBuildClassicTopLevelStatus(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		events     []state.Event
		wantStatus string
	}{
		{
			name:       "one firing",
			events:     []state.Event{firingEvent()},
			wantStatus: "firing",
		},
		{
			name:       "one resolved",
			events:     []state.Event{resolvedEvent()},
			wantStatus: "resolved",
		},
		{
			name:       "mixed batch is firing",
			events:     []state.Event{resolvedEvent(), firingEvent()},
			wantStatus: "firing",
		},
		{
			name:       "all resolved",
			events:     []state.Event{resolvedEvent(), resolvedEvent()},
			wantStatus: "resolved",
		},
		{
			// suppressed never occurs in classic mode; it must map to firing.
			name:       "suppressed maps to firing",
			events:     []state.Event{{Status: state.StatusSuppressed, Alert: firingEvent().Alert, DetectedAt: detectedAt}},
			wantStatus: "firing",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			body, err := BuildClassic(tc.events)
			if err != nil {
				t.Fatalf("BuildClassic: %v", err)
			}
			var decoded struct {
				Status string `json:"status"`
			}
			if err := json.Unmarshal(body, &decoded); err != nil {
				t.Fatalf("decode payload: %v", err)
			}
			if decoded.Status != tc.wantStatus {
				t.Errorf("top-level status = %q, want %q", decoded.Status, tc.wantStatus)
			}
		})
	}
}

// TestBuildClassicSuppressedAlertStatus checks that the defensive suppressed
// mapping also applies to the per-alert status field.
func TestBuildClassicSuppressedAlertStatus(t *testing.T) {
	t.Parallel()
	body, err := BuildClassic([]state.Event{{
		Status:     state.StatusSuppressed,
		Alert:      firingEvent().Alert,
		DetectedAt: detectedAt,
	}})
	if err != nil {
		t.Fatalf("BuildClassic: %v", err)
	}
	if !strings.Contains(string(body), `"status":"firing"`) {
		t.Errorf("payload %s must carry the firing alert status", body)
	}
	if strings.Contains(string(body), "suppressed") {
		t.Errorf("payload %s must not leak the suppressed status", body)
	}
}

// TestBuildClassicNilMapsAreEmptyObjects checks that nil labels and
// annotations render as empty objects, never null: Keep pops both fields.
func TestBuildClassicNilMapsAreEmptyObjects(t *testing.T) {
	t.Parallel()
	alert := firingEvent().Alert
	alert.Labels = nil
	alert.Annotations = nil
	body, err := BuildClassic([]state.Event{{Status: state.StatusFiring, Alert: alert, DetectedAt: detectedAt}})
	if err != nil {
		t.Fatalf("BuildClassic: %v", err)
	}

	var decoded struct {
		Alerts []struct {
			Labels      map[string]string `json:"labels"`
			Annotations map[string]string `json:"annotations"`
		} `json:"alerts"`
	}
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if len(decoded.Alerts) != 1 {
		t.Fatalf("alerts = %d, want 1", len(decoded.Alerts))
	}
	if decoded.Alerts[0].Labels == nil {
		t.Error("labels decoded to null, want an empty object")
	}
	if decoded.Alerts[0].Annotations == nil {
		t.Error("annotations decoded to null, want an empty object")
	}
	// The raw JSON must carry the braces, not the null literal.
	if !strings.Contains(string(body), `"labels":{}`) {
		t.Errorf("payload %s must render empty labels as {}", body)
	}
	if !strings.Contains(string(body), `"annotations":{}`) {
		t.Errorf("payload %s must render empty annotations as {}", body)
	}
}

// TestBuildClassicZeroTimesOmitted checks that zero startsAt and endsAt are
// omitted from the payload (pointer fields), while present times are kept.
func TestBuildClassicZeroTimesOmitted(t *testing.T) {
	t.Parallel()
	alert := firingEvent().Alert
	alert.StartsAt = time.Time{}
	alert.EndsAt = time.Time{}
	body, err := BuildClassic([]state.Event{{Status: state.StatusFiring, Alert: alert, DetectedAt: detectedAt}})
	if err != nil {
		t.Fatalf("BuildClassic: %v", err)
	}
	if strings.Contains(string(body), "startsAt") {
		t.Errorf("payload %s must omit the zero startsAt", body)
	}
	if strings.Contains(string(body), "endsAt") {
		t.Errorf("payload %s must omit the zero endsAt", body)
	}

	// One present timestamp stays in the payload.
	alert.StartsAt = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	body, err = BuildClassic([]state.Event{{Status: state.StatusFiring, Alert: alert, DetectedAt: detectedAt}})
	if err != nil {
		t.Fatalf("BuildClassic: %v", err)
	}
	if !strings.Contains(string(body), `"startsAt":"2026-01-01T00:00:00Z"`) {
		t.Errorf("payload %s must carry the present startsAt", body)
	}
}

// TestBuildClassicOrderPreserved checks that the alert order follows the
// event order (FR-P7).
func TestBuildClassicOrderPreserved(t *testing.T) {
	t.Parallel()
	first := firingEvent()
	second := resolvedEvent()
	second.Alert.Fingerprint = "relayed-fp-2"
	body, err := BuildClassic([]state.Event{first, second})
	if err != nil {
		t.Fatalf("BuildClassic: %v", err)
	}
	var decoded struct {
		Alerts []struct {
			Fingerprint string `json:"fingerprint"`
			Status      string `json:"status"`
		} `json:"alerts"`
	}
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if len(decoded.Alerts) != 2 {
		t.Fatalf("alerts = %d, want 2", len(decoded.Alerts))
	}
	if decoded.Alerts[0].Fingerprint != "relayed-fp-1" || decoded.Alerts[0].Status != "firing" {
		t.Errorf("first alert = %+v, want the firing event first", decoded.Alerts[0])
	}
	if decoded.Alerts[1].Fingerprint != "relayed-fp-2" || decoded.Alerts[1].Status != "resolved" {
		t.Errorf("second alert = %+v, want the resolved event second", decoded.Alerts[1])
	}
}

// TestBuildClassicDeterministic checks that the same events render to the
// same bytes on every run: map iteration order must never leak into JSON.
func TestBuildClassicDeterministic(t *testing.T) {
	t.Parallel()
	first, err := BuildClassic([]state.Event{firingEvent(), resolvedEvent()})
	if err != nil {
		t.Fatalf("BuildClassic: %v", err)
	}
	for i := 0; i < 20; i++ {
		again, err := BuildClassic([]state.Event{firingEvent(), resolvedEvent()})
		if err != nil {
			t.Fatalf("BuildClassic run %d: %v", i, err)
		}
		if !bytes.Equal(first, again) {
			t.Fatalf("payload changed across runs:\n%s\n%s", first, again)
		}
	}
}

// TestBuildClassicDecodesIntoGenericMap checks that the payload decodes into
// a generic map with the required top-level and per-alert keys.
func TestBuildClassicDecodesIntoGenericMap(t *testing.T) {
	t.Parallel()
	body, err := BuildClassic([]state.Event{firingEvent(), resolvedEvent()})
	if err != nil {
		t.Fatalf("BuildClassic: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if decoded["version"] != "4" {
		t.Errorf("version = %v, want \"4\"", decoded["version"])
	}
	status, ok := decoded["status"].(string)
	if !ok || (status != "firing" && status != "resolved") {
		t.Errorf("status = %v, want a webhook status string", decoded["status"])
	}
	alerts, ok := decoded["alerts"].([]any)
	if !ok || len(alerts) != 2 {
		t.Fatalf("alerts = %v, want two entries", decoded["alerts"])
	}
	requiredKeys := []string{"status", "labels", "annotations", "startsAt", "generatorURL", "fingerprint"}
	for i, a := range alerts {
		alert, ok := a.(map[string]any)
		if !ok {
			t.Fatalf("alerts[%d] is not an object: %v", i, a)
		}
		for _, key := range requiredKeys {
			if _, present := alert[key]; !present {
				t.Errorf("alerts[%d] misses the %q key", i, key)
			}
		}
	}
}

// TestBuildClassicEmptyBatchIsRejected checks the empty batch contract.
func TestBuildClassicEmptyBatchIsRejected(t *testing.T) {
	t.Parallel()
	if body, err := BuildClassic(nil); err == nil {
		t.Fatalf("BuildClassic(nil) succeeded with %s, want an error", body)
	}
	if body, err := BuildClassic([]state.Event{}); err == nil {
		t.Fatalf("BuildClassic(empty) succeeded with %s, want an error", body)
	}
}
