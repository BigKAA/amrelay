// Tests for the reconstructed alert of an orphan: the field mapping from the
// stored Keep DTO (classic and fork shapes, payload fallbacks) and the
// rendering of such an event through both dispatcher builders.
package reconcile

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/dispatcher"
	"github.com/BigKAA/amrelay/internal/keep"
	"github.com/BigKAA/amrelay/internal/state"
)

// classicOrphanPage is a query answer with one classic-mode alert DTO as
// Keep stores it: the payload is the raw Alertmanager webhook alert amrelay
// sent, the top-level fields repeat the final values. topStartsAt lets the
// tests plant a malformed timestamp to exercise the payload fallback.
func classicOrphanPage(topStartsAt string) string {
	return `{"limit":1000,"offset":0,"count":1,"results":[{` +
		`"fingerprint":"fp-classic-1","status":"firing",` +
		`"labels":{"alertname":"HighErrorRate","instance":"web-1","team":"ops"},` +
		`"annotations":{"summary":"stored summary"},` +
		`"startsAt":"` + topStartsAt + `","endsAt":null,` +
		`"generatorURL":"http://prom.example/graph?g=fp-classic-1",` +
		`"payload":{"labels":{"alertname":"FROM-PAYLOAD"},"annotations":{},` +
		`"startsAt":"2026-01-01T09:00:00Z","endsAt":"2026-01-01T09:30:00Z",` +
		`"generatorURL":"http://prom.example/payload-graph","fingerprint":"fp-classic-1",` +
		`"status":{"state":"active"}}}]}`
}

// forkOrphanPage is a query answer with one fork-mode DTO: lowercase final
// labels, the source fields, and the times and generatorURL inside payload.
const forkOrphanPage = `{"limit":1000,"offset":0,"count":1,"results":[{` +
	`"fingerprint":"fp-fork-1","status":"suppressed",` +
	`"labels":{"alertname":"higherrorrate","instance":"web-1"},` +
	`"annotations":{"summary":"stored summary"},` +
	`"startsAt":null,"endsAt":null,` +
	`"generatorURL":"",` +
	`"payload":{"startsAt":"2026-01-01T10:00:00Z","endsAt":"2026-01-01T10:30:00Z",` +
	`"generatorURL":"http://prom.example/fork-graph","silencedBy":["sil-1"]},` +
	`"sourceLabels":{"alertname":"HighErrorRate","instance":"web-1"},` +
	`"sourceFingerprint":"fp-source-1"}]}`

// classicOrphanPageWithEnvironment is a classic DTO whose environment label
// the formatter popped into the DTO field: the stored labels lack the key.
const classicOrphanPageWithEnvironment = `{"limit":1000,"offset":0,"count":1,"results":[{` +
	`"fingerprint":"fp-classic-env-1","status":"firing",` +
	`"labels":{"alertname":"HighErrorRate","instance":"web-1"},` +
	`"annotations":{},` +
	`"startsAt":"2026-01-01T10:00:00Z","endsAt":null,` +
	`"environment":"staging"}]}`

// forkOrphanPageWithEnvironment is a fork DTO with the popped environment
// field (the fork keeps the key out of the labels object the same way).
const forkOrphanPageWithEnvironment = `{"limit":1000,"offset":0,"count":1,"results":[{` +
	`"fingerprint":"fp-fork-env-1","status":"firing",` +
	`"labels":{"alertname":"higherrorrate","instance":"web-1"},` +
	`"annotations":{},` +
	`"startsAt":null,"endsAt":null,` +
	`"environment":"production"}]}`

// classicOrphanPageWithEnvironmentLabel stores an alert whose labels still
// carry the environment key: the DTO field must not override it.
const classicOrphanPageWithEnvironmentLabel = `{"limit":1000,"offset":0,"count":1,"results":[{` +
	`"fingerprint":"fp-classic-both-1","status":"firing",` +
	`"labels":{"alertname":"HighErrorRate","environment":"kept"},` +
	`"annotations":{},` +
	`"startsAt":"2026-01-01T10:00:00Z","endsAt":null,` +
	`"environment":"popped"}]}`

// emptyOrphanPage is a DTO with no labels, annotations or times at all.
const emptyOrphanPage = `{"limit":1000,"offset":0,"count":1,"results":[{` +
	`"fingerprint":"fp-bare-1","status":"firing"}]}`

// storedAlert decodes one stored DTO out of an answer page exactly as the
// keep client would, so the reconstruction input is the real wire shape.
func storedAlert(t *testing.T, page string) keep.Alert {
	t.Helper()
	var parsed struct {
		Results []keep.Alert `json:"results"`
	}
	if err := json.Unmarshal([]byte(page), &parsed); err != nil {
		t.Fatalf("decode stored DTO page: %v", err)
	}
	if len(parsed.Results) != 1 {
		t.Fatalf("page carries %d results, want 1", len(parsed.Results))
	}
	return parsed.Results[0]
}

// TestReconstructedAlertClassicDTO pins the field mapping of a classic-mode
// orphan: top-level values win, the payload only fills gaps, EndsAt is the
// detection time, and the configured-labels merger is never run (the stored
// labels are already final).
func TestReconstructedAlertClassicDTO(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	a := reconstructedAlert(storedAlert(t, classicOrphanPage("2026-01-01T10:00:00Z")), now)

	if a.Fingerprint != "fp-classic-1" {
		t.Errorf("Fingerprint = %q, want the verbatim Keep fingerprint", a.Fingerprint)
	}
	wantLabels := map[string]string{"alertname": "HighErrorRate", "instance": "web-1", "team": "ops"}
	if len(a.Labels) != len(wantLabels) {
		t.Fatalf("Labels = %v, want %v", a.Labels, wantLabels)
	}
	for k, v := range wantLabels {
		if a.Labels[k] != v {
			t.Errorf("Labels[%q] = %q, want %q (the top-level final set, not the payload)", k, a.Labels[k], v)
		}
	}
	if a.Annotations["summary"] != "stored summary" || len(a.Annotations) != 1 {
		t.Errorf("Annotations = %v, want the stored summary", a.Annotations)
	}
	if !a.StartsAt.Equal(time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)) {
		t.Errorf("StartsAt = %s, want the top-level stored startsAt", a.StartsAt)
	}
	if !a.EndsAt.Equal(now) {
		t.Errorf("EndsAt = %s, want the detection time %s (FR-C3), not the stored endsAt", a.EndsAt, now)
	}
	if a.GeneratorURL != "http://prom.example/graph?g=fp-classic-1" {
		t.Errorf("GeneratorURL = %q, want the top-level generatorURL", a.GeneratorURL)
	}
	if a.SourceLabels != nil || a.SourceFingerprint != "" {
		t.Errorf("source fields = %v/%q, want none when Keep returned none", a.SourceLabels, a.SourceFingerprint)
	}
}

// TestReconstructedAlertPayloadFallbacks pins the gaps the payload fills: a
// malformed top-level startsAt falls back to the payload, and a missing
// top-level generatorURL falls back to the payload generatorURL.
func TestReconstructedAlertPayloadFallbacks(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	// Malformed startsAt on the top level.
	a := reconstructedAlert(storedAlert(t, classicOrphanPage("not-a-time")), now)
	if !a.StartsAt.Equal(time.Date(2026, 1, 1, 9, 0, 0, 0, time.UTC)) {
		t.Errorf("StartsAt = %s, want the payload fallback startsAt", a.StartsAt)
	}
	if a.GeneratorURL != "http://prom.example/graph?g=fp-classic-1" {
		t.Errorf("GeneratorURL = %q, want the top-level generatorURL (it wins when present)", a.GeneratorURL)
	}

	// The fork DTO: top-level startsAt and generatorURL are empty, the
	// payload carries them, and the source fields round-trip.
	a = reconstructedAlert(storedAlert(t, forkOrphanPage), now)
	if !a.StartsAt.Equal(time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)) {
		t.Errorf("StartsAt = %s, want the payload startsAt (top-level null)", a.StartsAt)
	}
	if a.GeneratorURL != "http://prom.example/fork-graph" {
		t.Errorf("GeneratorURL = %q, want the payload generatorURL", a.GeneratorURL)
	}
	if a.SourceFingerprint != "fp-source-1" {
		t.Errorf("SourceFingerprint = %q, want the fork round-trip value", a.SourceFingerprint)
	}
	if a.SourceLabels["alertname"] != "HighErrorRate" {
		t.Errorf("SourceLabels = %v, want the originals behind the configured labels", a.SourceLabels)
	}

	// The bare DTO: nil maps become empty non-nil maps.
	a = reconstructedAlert(storedAlert(t, emptyOrphanPage), now)
	if a.Labels == nil || a.Annotations == nil {
		t.Fatalf("labels/annotations = %v/%v, want empty non-nil maps", a.Labels, a.Annotations)
	}
	if !a.EndsAt.Equal(now) {
		t.Errorf("EndsAt = %s, want the detection time %s", a.EndsAt, now)
	}
}

// classicWebhookAlert mirrors the fields of the classic webhook alert the
// rendering test asserts on.
type classicWebhookAlert struct {
	Status       string            `json:"status"`
	Labels       map[string]string `json:"labels"`
	Annotations  map[string]string `json:"annotations"`
	StartsAt     *string           `json:"startsAt"`
	EndsAt       *string           `json:"endsAt"`
	GeneratorURL string            `json:"generatorURL"`
	Fingerprint  string            `json:"fingerprint"`
}

// TestBuildClassicRendersReconstructedEvent verifies that BuildClassic
// renders a reconstructed orphan correctly: status resolved, endsAt = now,
// the fingerprint verbatim, objects not null.
func TestBuildClassicRendersReconstructedEvent(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	e := state.Event{
		Status:     state.StatusResolved,
		DetectedAt: now,
		Alert:      reconstructedAlert(storedAlert(t, classicOrphanPage("2026-01-01T10:00:00Z")), now),
	}
	body, err := dispatcher.BuildClassic([]state.Event{e})
	if err != nil {
		t.Fatalf("BuildClassic: %v", err)
	}

	var message struct {
		Version string                `json:"version"`
		Status  string                `json:"status"`
		Alerts  []classicWebhookAlert `json:"alerts"`
	}
	if err := json.Unmarshal(body, &message); err != nil {
		t.Fatalf("decode classic payload: %v", err)
	}
	if message.Status != state.StatusResolved || len(message.Alerts) != 1 {
		t.Fatalf("payload status = %q with %d alerts, want resolved with one alert", message.Status, len(message.Alerts))
	}
	a := message.Alerts[0]
	if a.Status != state.StatusResolved {
		t.Errorf("alert status = %q, want resolved", a.Status)
	}
	if a.Fingerprint != "fp-classic-1" {
		t.Errorf("fingerprint = %q, want the verbatim Keep fingerprint", a.Fingerprint)
	}
	if a.EndsAt == nil || *a.EndsAt != now.Format(time.RFC3339) {
		t.Errorf("endsAt = %v, want the detection time %s", a.EndsAt, now.Format(time.RFC3339))
	}
	if a.StartsAt == nil || *a.StartsAt != "2026-01-01T10:00:00Z" {
		t.Errorf("startsAt = %v, want the stored startsAt", a.StartsAt)
	}
	if a.GeneratorURL != "http://prom.example/graph?g=fp-classic-1" {
		t.Errorf("generatorURL = %q, want the stored generatorURL", a.GeneratorURL)
	}
	if a.Labels == nil || a.Annotations == nil {
		t.Errorf("labels/annotations render as null: %s", body)
	}
	if a.Labels["alertname"] != "HighErrorRate" || a.Labels["team"] != "ops" {
		t.Errorf("labels = %v, want the stored final set", a.Labels)
	}
}

// forkDTOView mirrors the fixed fork DTO fields the rendering test asserts
// on.
type forkDTOView struct {
	Status      string            `json:"status"`
	Labels      map[string]string `json:"labels"`
	Annotations map[string]string `json:"annotations"`
	Environment string            `json:"environment"`
	Payload     struct {
		StartsAt *string `json:"startsAt"`
		EndsAt   *string `json:"endsAt"`
	} `json:"payload"`
	Fingerprint       *string           `json:"fingerprint"`
	SourceLabels      map[string]string `json:"sourceLabels"`
	SourceFingerprint *string           `json:"sourceFingerprint"`
	EndsAt            *string           `json:"endsAt"`
}

// TestBuildForkRendersReconstructedEvent verifies that BuildFork renders a
// reconstructed orphan correctly, covering the nil SourceLabels rule: an
// alert without source fields renders its final labels and its fingerprint
// as the source identity, an alert with source fields carries them.
func TestBuildForkRendersReconstructedEvent(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	cases := []struct {
		name                  string
		page                  string
		wantFingerprint       string
		wantLabels            map[string]string
		wantSourceLabels      map[string]string
		wantSourceFingerprint string
	}{
		{
			name:                  "no source fields",
			page:                  classicOrphanPage("2026-01-01T10:00:00Z"),
			wantFingerprint:       "fp-classic-1",
			wantLabels:            map[string]string{"alertname": "HighErrorRate", "instance": "web-1", "team": "ops"},
			wantSourceLabels:      map[string]string{"alertname": "HighErrorRate", "instance": "web-1", "team": "ops"},
			wantSourceFingerprint: "fp-classic-1",
		},
		{
			name:                  "fork source fields carried",
			page:                  forkOrphanPage,
			wantFingerprint:       "fp-fork-1",
			wantLabels:            map[string]string{"alertname": "higherrorrate", "instance": "web-1"},
			wantSourceLabels:      map[string]string{"alertname": "HighErrorRate", "instance": "web-1"},
			wantSourceFingerprint: "fp-source-1",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := state.Event{
				Status:     state.StatusResolved,
				DetectedAt: now,
				Alert:      reconstructedAlert(storedAlert(t, tc.page), now),
			}
			body, err := dispatcher.BuildFork([]state.Event{e})
			if err != nil {
				t.Fatalf("BuildFork: %v", err)
			}
			var dtos []forkDTOView
			if err := json.Unmarshal(body, &dtos); err != nil {
				t.Fatalf("decode fork payload: %v", err)
			}
			if len(dtos) != 1 {
				t.Fatalf("payload carries %d DTOs, want 1", len(dtos))
			}
			d := dtos[0]
			if d.Status != state.StatusResolved {
				t.Errorf("status = %q, want resolved", d.Status)
			}
			if d.Fingerprint == nil || *d.Fingerprint != tc.wantFingerprint {
				t.Errorf("fingerprint = %v, want the verbatim %q", d.Fingerprint, tc.wantFingerprint)
			}
			if len(d.SourceLabels) != len(tc.wantSourceLabels) {
				t.Errorf("sourceLabels = %v, want %v", d.SourceLabels, tc.wantSourceLabels)
			}
			for k, v := range tc.wantSourceLabels {
				if d.SourceLabels[k] != v {
					t.Errorf("sourceLabels[%q] = %q, want %q", k, d.SourceLabels[k], v)
				}
			}
			if d.SourceFingerprint == nil || *d.SourceFingerprint != tc.wantSourceFingerprint {
				t.Errorf("sourceFingerprint = %v, want %q", d.SourceFingerprint, tc.wantSourceFingerprint)
			}
			if d.EndsAt == nil || *d.EndsAt != now.Format(time.RFC3339) {
				t.Errorf("endsAt = %v, want the detection time %s", d.EndsAt, now.Format(time.RFC3339))
			}
			if d.Payload.EndsAt == nil || *d.Payload.EndsAt != now.Format(time.RFC3339) {
				t.Errorf("payload.endsAt = %v, want the detection time %s", d.Payload.EndsAt, now.Format(time.RFC3339))
			}
			// The labels render as an object in their final form; in fork
			// mode they are already lowercased and BuildFork lowercases
			// again idempotently.
			if len(d.Labels) != len(tc.wantLabels) {
				t.Errorf("labels = %v, want %v", d.Labels, tc.wantLabels)
			}
			for k, v := range tc.wantLabels {
				if d.Labels[k] != v {
					t.Errorf("labels[%q] = %q, want %q", k, d.Labels[k], v)
				}
			}
			if d.Labels == nil || d.Annotations == nil {
				t.Errorf("labels/annotations render as null: %s", body)
			}
		})
	}
}

// TestNilMapsRenderAsObjects checks the bare DTO through both builders: nil
// stored maps must surface as empty objects, never as null.
func TestNilMapsRenderAsObjects(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	e := state.Event{
		Status:     state.StatusResolved,
		DetectedAt: now,
		Alert:      reconstructedAlert(storedAlert(t, emptyOrphanPage), now),
	}
	if e.Alert.Labels == nil || e.Alert.Annotations == nil {
		t.Fatalf("labels/annotations = %v/%v, want empty non-nil maps", e.Alert.Labels, e.Alert.Annotations)
	}

	for name, build := range map[string]func([]state.Event) ([]byte, error){
		"classic": dispatcher.BuildClassic,
		"fork":    dispatcher.BuildFork,
	} {
		body, err := build([]state.Event{e})
		if err != nil {
			t.Fatalf("%s builder: %v", name, err)
		}
		if strings.Contains(string(body), `"labels":null`) || strings.Contains(string(body), `"annotations":null`) {
			t.Errorf("%s payload renders null maps: %s", name, body)
		}
	}
}

// TestReconstructedAlertEnvironmentRoundTrip pins the environment round
// trip: Keep's Prometheus formatter pops the environment label into the DTO
// field in BOTH modes (the stored labels never carry the key), so the
// reconstruction puts the field back into the labels - a stored label wins
// over the DTO field, and a missing field adds nothing.
func TestReconstructedAlertEnvironmentRoundTrip(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	// Fork DTO: the popped field returns into the labels.
	a := reconstructedAlert(storedAlert(t, forkOrphanPageWithEnvironment), now)
	if a.Labels["environment"] != "production" {
		t.Errorf("fork Labels[environment] = %q, want the popped production", a.Labels["environment"])
	}

	// Classic DTO: the classic endpoint runs the same formatter pop.
	a = reconstructedAlert(storedAlert(t, classicOrphanPageWithEnvironment), now)
	if a.Labels["environment"] != "staging" {
		t.Errorf("classic Labels[environment] = %q, want the popped staging", a.Labels["environment"])
	}

	// Labels that already carry the key win over the DTO field.
	a = reconstructedAlert(storedAlert(t, classicOrphanPageWithEnvironmentLabel), now)
	if a.Labels["environment"] != "kept" {
		t.Errorf("Labels[environment] = %q, want the stored label kept over the DTO field", a.Labels["environment"])
	}

	// A DTO without the field adds nothing.
	a = reconstructedAlert(storedAlert(t, forkOrphanPage), now)
	if _, ok := a.Labels["environment"]; ok {
		t.Errorf("Labels[environment] = %q, want no key when the DTO field is absent", a.Labels["environment"])
	}
}

// TestBuildCarriesEnvironmentAgain renders the rebuilt orphans through both
// builders: the classic webhook carries the environment label again, and the
// fork DTO keeps the original environment in its field (BuildFork pops it
// out of the labels, exactly like the formatter that produced the stored
// DTO).
func TestBuildCarriesEnvironmentAgain(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	// Classic: the environment label rides in labels again.
	e := state.Event{
		Status:     state.StatusResolved,
		DetectedAt: now,
		Alert:      reconstructedAlert(storedAlert(t, classicOrphanPageWithEnvironment), now),
	}
	body, err := dispatcher.BuildClassic([]state.Event{e})
	if err != nil {
		t.Fatalf("BuildClassic: %v", err)
	}
	var message struct {
		Alerts []classicWebhookAlert `json:"alerts"`
	}
	if err := json.Unmarshal(body, &message); err != nil {
		t.Fatalf("decode classic payload: %v\nbody: %s", err, body)
	}
	if len(message.Alerts) != 1 {
		t.Fatalf("classic payload carries %d alerts, want 1", len(message.Alerts))
	}
	if got := message.Alerts[0].Labels["environment"]; got != "staging" {
		t.Errorf("classic webhook labels[environment] = %q, want staging:\n%s", got, body)
	}

	// Fork: the DTO field carries the original environment, the labels do
	// not (the pop happens again on the way out).
	e = state.Event{
		Status:     state.StatusResolved,
		DetectedAt: now,
		Alert:      reconstructedAlert(storedAlert(t, forkOrphanPageWithEnvironment), now),
	}
	body, err = dispatcher.BuildFork([]state.Event{e})
	if err != nil {
		t.Fatalf("BuildFork: %v", err)
	}
	var dtos []forkDTOView
	if err := json.Unmarshal(body, &dtos); err != nil {
		t.Fatalf("decode fork payload: %v\nbody: %s", err, body)
	}
	if len(dtos) != 1 {
		t.Fatalf("fork payload carries %d DTOs, want 1", len(dtos))
	}
	if dtos[0].Environment != "production" {
		t.Errorf("fork DTO environment = %q, want production:\n%s", dtos[0].Environment, body)
	}
	if _, ok := dtos[0].Labels["environment"]; ok {
		t.Errorf("fork DTO labels carry environment: %v (the formatter pops it into the field)", dtos[0].Labels)
	}
}
