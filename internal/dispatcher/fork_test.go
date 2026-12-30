// Tests for the fork DTO builder. TestForkConformance runs every fixture
// case the fork's Prometheus provider formatter produced
// (internal/keep/testdata/fork_formatter_fixtures.json, regenerated with
// tools/gen-fixtures.sh after every fork update) and pins BuildFork to it
// field by field; the other tests cover the suppressed status, the source
// fields and the batch contracts.
package dispatcher

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/config"
	"github.com/BigKAA/amrelay/internal/keep"
	"github.com/BigKAA/amrelay/internal/labels"
	"github.com/BigKAA/amrelay/internal/state"
)

// fixtureFilePath is the committed fixture document, relative to this
// package directory.
const fixtureFilePath = "../keep/testdata/fork_formatter_fixtures.json"

// conformanceDetectedAt is the poll time the conformance events carry; the
// fixture DTOs are only asserted on the lastReceived format.
var conformanceDetectedAt = time.Date(2026, 3, 2, 8, 30, 0, 0, time.UTC)

// fixtureDocument mirrors the JSON the generator writes.
type fixtureDocument struct {
	ForkCommit string         `json:"fork_commit"`
	DtoFields  []fixtureField `json:"dto_fields"`
	Cases      []fixtureCase  `json:"cases"`
	Skipped    []fixtureShoot `json:"skipped"`
}

// fixtureField is one entry of the dto_fields section: an AlertDto attribute
// name, its alias when the model sets one, the default marker (null when the
// runtime attribute can be None, so the fork's setattr loop overwrites it)
// and the raw_string_ok marker (true when the declared type validates the raw
// string "qa"; null when it does not and the runtime attribute can be None).
type fixtureField struct {
	Name        string `json:"name"`
	Alias       string `json:"alias,omitempty"`
	Default     any    `json:"default"`
	RawStringOK *bool  `json:"raw_string_ok"`
}

type fixtureCase struct {
	Name             string         `json:"name"`
	Input            map[string]any `json:"input"`
	Output           map[string]any `json:"output"`
	Nondeterministic []string       `json:"nondeterministic"`
}

// fixtureShoot is a case the fork formatter itself rejected.
type fixtureShoot struct {
	Name  string `json:"name"`
	Error string `json:"error"`
}

// loadForkFixtures reads and decodes the committed fixture document.
func loadForkFixtures(t *testing.T) fixtureDocument {
	t.Helper()
	raw, err := os.ReadFile(filepath.Clean(fixtureFilePath))
	if err != nil {
		t.Fatalf("read fixtures: %v", err)
	}
	var doc fixtureDocument
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("decode fixtures: %v", err)
	}
	if len(doc.Cases) == 0 {
		t.Fatalf("fixture file carries no cases")
	}
	if doc.ForkCommit == "" || doc.ForkCommit == "unknown" {
		t.Fatalf("fixture file does not record a fork commit: %q", doc.ForkCommit)
	}
	return doc
}

// fixtureFields is the fixed list of DTO fields the conformance test
// compares; everything else in the fixture output is either a top-level
// label attribute or a field the relay does not carry.
var fixtureFields = []string{
	"id", "name", "status", "severity", "environment", "service", "source",
	"labels", "annotations", "description", "payload", "fingerprint",
	"sourceLabels", "sourceFingerprint", "generatorURL", "startsAt",
	"endsAt", "value", "instance", "job",
}

// forkUUIDPattern matches an RFC 4122 version 4 UUID.
var forkUUIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// TestForkConformance pins BuildFork to the fork formatter fixtures: for
// every case the webhook-shaped input becomes a single firing event, and
// every field of the fixed list must repeat the fixture output.
//
// Comparison rules (documented decisions):
//   - Timestamps: the fixture strings are parsed and re-rendered in
//     RFC3339 before comparing. The Alertmanager zero-time sentinel
//     0001-01-01T00:00:00Z decodes into the Go zero time; amrelay omits
//     zero times, so a sentinel (or null, or absent) fixture value accepts
//     an absent or null amrelay value.
//   - Fields the fixture carries as null or does not carry at all accept
//     an absent or null amrelay value; the amrelay DTO renders those
//     optional fields as explicit null, never omits them.
//   - lastReceived is asserted by RFC3339 format only (the formatter uses
//     now()).
//   - Fields marked "nondeterministic" in the fixture are skipped.
//   - payload: the known keys (startsAt, endsAt, generatorURL) follow the
//     timestamp rules above; unknown fixture payload keys (receivers,
//     arbitrary input extras) are skipped because the relay's alert model
//     never decodes them; every amrelay payload key must exist in the
//     fixture payload or be silencedBy.
//   - Every top-level label attribute present in the fixture output is
//     compared against its lowercased input label value.
//   - A fixture key that is one of the reserved attribute names
//     (forkReservedAttributes: the AlertDto fields the fork never
//     overwrites, plus the url and description_format divergences) is
//     expected suppressed: amrelay emits neither the field nor the
//     attribute, while the fixture may carry the fork's field value (the
//     raw setattr result for the divergences).
func TestForkConformance(t *testing.T) {
	t.Parallel()
	doc := loadForkFixtures(t)
	for _, tc := range doc.Cases {
		tc := tc
		t.Run(tc.Name, func(t *testing.T) {
			t.Parallel()
			body, err := BuildFork([]state.Event{fixtureEvent(tc.Input)})
			if err != nil {
				t.Fatalf("BuildFork: %v", err)
			}
			var decoded []map[string]any
			if err := json.Unmarshal(body, &decoded); err != nil {
				t.Fatalf("decode payload %s: %v", body, err)
			}
			if len(decoded) != 1 {
				t.Fatalf("payload carries %d DTOs, want 1: %s", len(decoded), body)
			}
			compareFixtureDTO(t, tc, decoded[0])
		})
	}
}

// TestForkConformanceSkippedList pins the cases the fork formatter itself
// cannot run: they must stay recorded in the fixture document so a fork
// update that fixes them is noticed.
func TestForkConformanceSkippedList(t *testing.T) {
	t.Parallel()
	doc := loadForkFixtures(t)
	names := make([]string, 0, len(doc.Skipped))
	for _, shoot := range doc.Skipped {
		names = append(names, shoot.Name)
		if shoot.Error == "" {
			t.Errorf("skipped case %q carries no error text", shoot.Name)
		}
	}
	want := []string{"id-uuid"}
	if strings.Join(names, ",") != strings.Join(want, ",") {
		t.Errorf("skipped cases = %v, want %v: a fork update changed the formatter behavior", names, want)
	}
}

// TestForkReservedAttributesFollowModel derives the reserved set from the
// fixture document - every AlertDto attribute name whose default marker is
// not null (the fork's setattr loop only skips attributes that cannot be
// None) - plus the two documented divergences, url and description_format,
// and requires the builder's set to equal the derivation exactly. A fork
// model change therefore surfaces at the next fixture regeneration.
//
// The test also pins the raw-string safety of the fields the builder lets
// through as top-level extras: a lowercased label key can reach a declared
// AlertDto field only when the declared name is itself all-lowercase
// (Python attribute lookup is case-sensitive, and the fork lowercases every
// label before its setattr loop), and for such a field the fork writes the
// raw label value into the declared field while amrelay emits the same key
// as an extra exactly when the name is in neither suppression set. The
// generic endpoint then validates that key against the field's declared
// type, so the fixture must record raw_string_ok == true for it; otherwise
// a label of that name would fail pydantic validation (422, the whole batch
// is dropped) with no other test failing. Because pydantic populates fields
// by alias too, the test also pins that no dto_fields entry carries an
// alias different from its name: an all-lowercase alias would open a
// validation path neither suppression set covers.
func TestForkReservedAttributesFollowModel(t *testing.T) {
	t.Parallel()
	doc := loadForkFixtures(t)
	if len(doc.DtoFields) == 0 {
		t.Fatalf("fixture file carries no dto_fields section")
	}
	expected := make(map[string]bool, len(doc.DtoFields)+2)
	for _, field := range doc.DtoFields {
		if field.Default != nil {
			expected[field.Name] = true
		}
	}
	expected["url"] = true
	expected["description_format"] = true
	if !maps.Equal(forkReservedAttributes, expected) {
		t.Fatalf("forkReservedAttributes drifted from the fork model:\n got %v\nwant %v\nregenerate the fixtures after a fork update",
			sortedKeySet(forkReservedAttributes), sortedKeySet(expected))
	}
	for _, field := range doc.DtoFields {
		lower := strings.ToLower(field.Name)
		if lower != field.Name || forkFixedLowercaseFields[lower] || forkReservedAttributes[lower] {
			continue
		}
		if field.RawStringOK == nil || !*field.RawStringOK {
			t.Fatalf("AlertDto field %q is reachable by a label key (all-lowercase name in neither suppression set) but the fixture records raw_string_ok = %s: a label of this name would reach the generic endpoint as a top-level key and fail pydantic validation (422, the whole batch is dropped). Add the field to the deliberate divergences in forkReservedAttributes or suppress it, then regenerate the fixtures",
				field.Name, rawStringOKRendering(field))
		}
	}
	// The generator records the alias of every field that sets one, but the
	// derivation above and both suppression sets use attribute NAMES only:
	// pydantic also populates fields by alias, so an all-lowercase alias
	// would give a label with that name a second validation path into the
	// model that neither set covers. Pin that no field carries an alias
	// different from its name; a fork model change that adds one must be
	// handled deliberately.
	for _, field := range doc.DtoFields {
		if field.Alias != "" && field.Alias != field.Name {
			t.Fatalf("AlertDto field %q declares alias %q different from its name: pydantic populates fields by alias too, so an all-lowercase alias would open a validation path for a label of that name that neither suppression set (forkFixedLowercaseFields, forkReservedAttributes) covers. Add the field to the deliberate divergences in forkReservedAttributes or suppress it, then regenerate the fixtures",
				field.Name, field.Alias)
		}
	}
}

// rawStringOKRendering renders the nullable raw_string_ok marker for a
// failure message: null, true or false.
func rawStringOKRendering(field fixtureField) string {
	switch {
	case field.RawStringOK == nil:
		return "null"
	case *field.RawStringOK:
		return "true"
	default:
		return "false"
	}
}

// sortedKeySet renders a key set in sorted order for failure messages.
func sortedKeySet(set map[string]bool) []string {
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// fixtureEvent turns one fixture webhook alert into a firing event the way
// the poller delivers it: undecorated (no configured labels), so
// SourceLabels is nil and the relay uses Alert.Labels.
func fixtureEvent(input map[string]any) state.Event {
	alert := alertmanager.Alert{
		Labels:       stringMap(input["labels"]),
		Annotations:  stringMap(input["annotations"]),
		StartsAt:     anyTime(input["startsAt"]),
		EndsAt:       anyTime(input["endsAt"]),
		GeneratorURL: anyString(input["generatorURL"]),
		Fingerprint:  anyString(input["fingerprint"]),
	}
	return state.Event{Status: state.StatusFiring, Alert: alert, DetectedAt: conformanceDetectedAt}
}

// compareFixtureDTO walks the fixed field list plus the label attributes.
func compareFixtureDTO(t *testing.T, tc fixtureCase, got map[string]any) {
	t.Helper()
	skipped := map[string]bool{}
	for _, name := range tc.Nondeterministic {
		skipped[name] = true
	}

	for _, field := range fixtureFields {
		want := tc.Output[field]
		if skipped[field] {
			continue
		}
		switch field {
		case "id", "name", "status", "severity", "environment", "description":
			compareStringField(t, tc.Name, field, want, got[field])
		case "service":
			compareNullableString(t, tc.Name, field, want, got[field])
		case "source":
			compareSource(t, tc.Name, want, got[field])
		case "labels", "annotations", "sourceLabels":
			compareStringMap(t, tc.Name, field, want, got[field])
		case "payload":
			comparePayload(t, tc.Name, want, got[field])
		case "fingerprint", "sourceFingerprint":
			compareStringField(t, tc.Name, field, want, got[field])
		case "generatorURL":
			compareNullableString(t, tc.Name, field, want, got[field])
		case "startsAt", "endsAt":
			compareTimestamp(t, tc.Name, field, want, got[field])
		case "value", "instance", "job":
			compareStringField(t, tc.Name, field, want, got[field])
		}
	}

	// lastReceived: format only.
	lastReceived, ok := got["lastReceived"].(string)
	if !ok {
		t.Fatalf("lastReceived = %v, want an RFC3339 string", got["lastReceived"])
	}
	if _, err := time.Parse(time.RFC3339, lastReceived); err != nil {
		t.Errorf("lastReceived %q is not RFC3339: %v", lastReceived, err)
	}

	// Every top-level label attribute of the fixture output must carry the
	// lowercased input label value.
	lowerLabels := lowerKeys(stringMap(tc.Input["labels"]))
	for key := range tc.Output {
		if fixedFixtureField(key) {
			continue
		}
		if forkReservedAttributes[key] {
			// The fork carries this reserved name only as its own field
			// value (the raw setattr result for url and description_format);
			// amrelay suppresses it, so null or absent is expected.
			if gotValue, present := got[key]; present && gotValue != nil {
				t.Errorf("%s: reserved attribute %q must stay suppressed, got %v", tc.Name, key, gotValue)
			}
			continue
		}
		labelValue, isLabel := lowerLabels[key]
		if !isLabel {
			// Input extra fields (receivers and friends) are not reproduced
			// by the relay; they are neither label attributes nor fixed
			// fields and are skipped here.
			continue
		}
		gotValue, present := got[key]
		if !present {
			t.Errorf("%s: top-level label attribute %q missing, want %q", tc.Name, key, labelValue)
			continue
		}
		if s, _ := gotValue.(string); s != labelValue {
			t.Errorf("%s: top-level label attribute %q = %v, want %q", tc.Name, key, gotValue, labelValue)
		}
	}
}

// fixedFixtureField reports whether a fixture output key is one of the
// compared fixed fields (or lastReceived, asserted separately).
func fixedFixtureField(key string) bool {
	if key == "lastReceived" {
		return true
	}
	for _, field := range fixtureFields {
		if field == key {
			return true
		}
	}
	return false
}

// compareStringField requires an exact string match for a non-null fixture
// value.
func compareStringField(t *testing.T, caseName, field string, want, got any) {
	t.Helper()
	wantString, ok := want.(string)
	if !ok {
		t.Fatalf("%s: fixture %s = %v, want a string", caseName, field, want)
	}
	if got != wantString {
		t.Errorf("%s: %s = %v, want %q", caseName, field, got, wantString)
	}
}

// compareNullableString: fixture null (or absent) accepts an absent or null
// amrelay value (the amrelay DTO renders those fields as explicit null);
// a fixture string must match exactly.
func compareNullableString(t *testing.T, caseName, field string, want, got any) {
	t.Helper()
	if want == nil {
		if got != nil {
			t.Errorf("%s: %s = %v, want null or absent for a null fixture value", caseName, field, got)
		}
		return
	}
	compareStringField(t, caseName, field, want, got)
}

// compareTimestamp applies the timestamp rules: absent, null and the
// zero-time sentinel accept an absent or null amrelay value; a real
// timestamp must match after RFC3339 normalization.
func compareTimestamp(t *testing.T, caseName, field string, want, got any) {
	t.Helper()
	if want == nil {
		if got != nil {
			t.Errorf("%s: %s = %v, want null or absent for a null fixture value", caseName, field, got)
		}
		return
	}
	wantString, ok := want.(string)
	if !ok {
		t.Fatalf("%s: fixture %s = %v, want a string", caseName, field, want)
	}
	parsed, err := time.Parse(time.RFC3339, wantString)
	if err != nil {
		t.Fatalf("%s: fixture %s %q is not RFC3339: %v", caseName, field, wantString, err)
	}
	if parsed.IsZero() {
		// The zero-time sentinel: amrelay omits zero times.
		if got != nil {
			t.Errorf("%s: %s = %v, want null or absent for the zero-time sentinel", caseName, field, got)
		}
		return
	}
	normalized := parsed.Format(time.RFC3339)
	if got != normalized {
		t.Errorf("%s: %s = %v, want %q", caseName, field, got, normalized)
	}
}

// compareSource requires the ["prometheus"] source list.
func compareSource(t *testing.T, caseName string, want, got any) {
	t.Helper()
	wantList, ok := want.([]any)
	if !ok {
		t.Fatalf("%s: fixture source = %v, want a list", caseName, want)
	}
	gotList, ok := got.([]any)
	if !ok {
		t.Fatalf("%s: source = %v, want a list", caseName, got)
	}
	if len(wantList) != len(gotList) {
		t.Fatalf("%s: source = %v, want %v", caseName, got, wantList)
	}
	for i, w := range wantList {
		if gotList[i] != w {
			t.Errorf("%s: source[%d] = %v, want %v", caseName, i, gotList[i], w)
		}
	}
}

// compareStringMap requires exact equality of two string maps.
func compareStringMap(t *testing.T, caseName, field string, want, got any) {
	t.Helper()
	wantMap := stringMap(want)
	gotMap := stringMap(got)
	if len(wantMap) != len(gotMap) {
		t.Errorf("%s: %s = %v, want %v", caseName, field, gotMap, wantMap)
		return
	}
	for k, v := range wantMap {
		gotValue, present := gotMap[k]
		if !present {
			t.Errorf("%s: %s misses %q (want %q)", caseName, field, k, v)
			continue
		}
		if gotValue != v {
			t.Errorf("%s: %s[%q] = %q, want %q", caseName, field, k, gotValue, v)
		}
	}
}

// comparePayload applies the payload rules of the conformance doc comment.
func comparePayload(t *testing.T, caseName string, want, got any) {
	t.Helper()
	wantPayload, ok := want.(map[string]any)
	if !ok {
		t.Fatalf("%s: fixture payload = %v, want an object", caseName, want)
	}
	gotPayload, ok := got.(map[string]any)
	if !ok {
		t.Fatalf("%s: payload = %v, want an object", caseName, got)
	}
	for _, key := range []string{"startsAt", "endsAt", "generatorURL"} {
		wantValue := wantPayload[key]
		gotValue := gotPayload[key]
		if key == "generatorURL" {
			compareNullableString(t, caseName, "payload."+key, wantValue, gotValue)
			continue
		}
		compareTimestamp(t, caseName, "payload."+key, wantValue, gotValue)
	}
	for key := range gotPayload {
		if _, known := wantPayload[key]; !known && key != "silencedBy" {
			t.Errorf("%s: payload carries unexpected key %q not present in the fixture payload", caseName, key)
		}
	}
}

// stringMap converts a decoded JSON object into a string map.
func stringMap(value any) map[string]string {
	raw, ok := value.(map[string]any)
	if !ok {
		return map[string]string{}
	}
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		s, _ := v.(string)
		out[k] = s
	}
	return out
}

// anyString extracts a string, "" for null or absent.
func anyString(value any) string {
	s, _ := value.(string)
	return s
}

// anyTime parses an RFC3339 fixture string; a missing value is the zero
// time.
func anyTime(value any) time.Time {
	s, _ := value.(string)
	if s == "" {
		return time.Time{}
	}
	parsed, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}
	}
	return parsed
}

// forkEvent is the shared event builder of the unit tests below.
func forkEvent(status string) state.Event {
	return state.Event{
		Status: status,
		Alert: alertmanager.Alert{
			Labels: map[string]string{
				"alertname": "DiskPressure",
				"instance":  "node-1",
				"severity":  "warning",
			},
			Annotations: map[string]string{"summary": "disk pressure"},
			StartsAt:    time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC),
			Fingerprint: "relayed-fp",
		},
		DetectedAt: conformanceDetectedAt,
	}
}

// decodeForkArray renders one batch and decodes the DTO array.
func decodeForkArray(t *testing.T, events []state.Event) []map[string]any {
	t.Helper()
	body, err := BuildFork(events)
	if err != nil {
		t.Fatalf("BuildFork: %v", err)
	}
	var decoded []map[string]any
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("decode payload %s: %v", body, err)
	}
	return decoded
}

// TestBuildForkSuppressedCarriesSilencedBy checks FR-F4: a suppressed event
// renders the suppressed status and its payload carries the silencedBy
// list.
func TestBuildForkSuppressedCarriesSilencedBy(t *testing.T) {
	t.Parallel()
	for _, silencedBy := range [][]string{{"silence-1", "silence-2"}, {}} {
		event := forkEvent(state.StatusSuppressed)
		event.Alert.Status.SilencedBy = silencedBy
		decoded := decodeForkArray(t, []state.Event{event})
		if len(decoded) != 1 {
			t.Fatalf("DTOs = %d, want 1", len(decoded))
		}
		if got := decoded[0]["status"]; got != state.StatusSuppressed {
			t.Errorf("status = %v, want suppressed", got)
		}
		payload, ok := decoded[0]["payload"].(map[string]any)
		if !ok {
			t.Fatalf("payload = %v, want an object", decoded[0]["payload"])
		}
		gotList, ok := payload["silencedBy"].([]any)
		if !ok {
			t.Fatalf("payload.silencedBy = %v, want the list %v", payload["silencedBy"], silencedBy)
		}
		if len(gotList) != len(silencedBy) {
			t.Fatalf("payload.silencedBy = %v, want %v", gotList, silencedBy)
		}
		for i, want := range silencedBy {
			if gotList[i] != want {
				t.Errorf("payload.silencedBy[%d] = %v, want %v", i, gotList[i], want)
			}
		}
	}
}

// TestBuildForkFiringOmitsSilencedBy checks that a firing event never
// carries the silencedBy payload key, even when the alert still remembers
// its last silence block.
func TestBuildForkFiringOmitsSilencedBy(t *testing.T) {
	t.Parallel()
	event := forkEvent(state.StatusFiring)
	event.Alert.Status.SilencedBy = []string{"silence-1"}
	decoded := decodeForkArray(t, []state.Event{event})
	payload, ok := decoded[0]["payload"].(map[string]any)
	if !ok {
		t.Fatalf("payload = %v, want an object", decoded[0]["payload"])
	}
	if _, present := payload["silencedBy"]; present {
		t.Errorf("payload of a firing event carries silencedBy: %v", payload)
	}
}

// TestBuildForkConfiguredLabelsVsSource checks FR-F3: the final labels (the
// configured ones included, lowercased) land in labels, the original labels
// in sourceLabels with their original case, and the fingerprints stay
// apart: sourceFingerprint the Alertmanager one, fingerprint the relayed
// recomputation.
func TestBuildForkConfiguredLabelsVsSource(t *testing.T) {
	t.Parallel()
	event := forkEvent(state.StatusFiring)
	event.Alert.Labels = map[string]string{
		"alertname":   "DiskPressure",
		"instance":    "node-1",
		"severity":    "warning",
		"environment": "prod", // configured by the labels merger
		"Team":        "infra",
	}
	event.Alert.SourceLabels = map[string]string{
		"alertname": "DiskPressure",
		"instance":  "node-1",
		"severity":  "warning",
		"Team":      "infra",
	}
	event.Alert.Fingerprint = "relayed-fp"
	event.Alert.SourceFingerprint = "source-fp"
	decoded := decodeForkArray(t, []state.Event{event})
	dto := decoded[0]

	labels := stringMap(dto["labels"])
	// environment is popped from the labels object into the top-level field.
	wantLabels := map[string]string{
		"alertname": "DiskPressure",
		"instance":  "node-1",
		"severity":  "warning",
		"team":      "infra",
	}
	if len(labels) != len(wantLabels) {
		t.Fatalf("labels = %v, want %v", labels, wantLabels)
	}
	for k, v := range wantLabels {
		if labels[k] != v {
			t.Errorf("labels[%q] = %q, want %q", k, labels[k], v)
		}
	}

	sourceLabels := stringMap(dto["sourceLabels"])
	if len(sourceLabels) != 4 || sourceLabels["Team"] != "infra" || sourceLabels["alertname"] != "DiskPressure" {
		t.Errorf("sourceLabels = %v, want the original case kept without the configured label", sourceLabels)
	}
	if _, leaked := sourceLabels["environment"]; leaked {
		t.Errorf("sourceLabels carries the configured environment label: %v", sourceLabels)
	}
	if dto["sourceFingerprint"] != "source-fp" {
		t.Errorf("sourceFingerprint = %v, want the Alertmanager fingerprint", dto["sourceFingerprint"])
	}
	if dto["fingerprint"] != "relayed-fp" {
		t.Errorf("fingerprint = %v, want the relayed fingerprint", dto["fingerprint"])
	}
	if dto["environment"] != "prod" {
		t.Errorf("environment = %v, want prod from the configured label", dto["environment"])
	}
}

// TestBuildForkSourceFieldsFallbackWithoutConfiguredLabels checks the
// fallback: without configured labels SourceLabels is nil and the DTO uses
// the alert labels; an absent fingerprint renders as null.
func TestBuildForkSourceFieldsFallbackWithoutConfiguredLabels(t *testing.T) {
	t.Parallel()
	event := forkEvent(state.StatusFiring)
	event.Alert.SourceLabels = nil
	event.Alert.SourceFingerprint = ""
	event.Alert.Fingerprint = ""
	decoded := decodeForkArray(t, []state.Event{event})
	dto := decoded[0]
	if got := stringMap(dto["sourceLabels"]); len(got) != 3 || got["alertname"] != "DiskPressure" {
		t.Errorf("sourceLabels = %v, want the alert labels", got)
	}
	if got := dto["sourceFingerprint"]; got != nil {
		t.Errorf("sourceFingerprint = %v, want null for an absent fingerprint", got)
	}
	if got := dto["fingerprint"]; got != nil {
		t.Errorf("fingerprint = %v, want null for an absent fingerprint", got)
	}
}

// TestBuildForkDescriptionFallbacks pins the description chain: the exact
// description annotation wins, an empty one falls to summary, no
// annotations fall to the id, and a capital-D Description stays in the
// lowercased annotations while the description field falls back.
func TestBuildForkDescriptionFallbacks(t *testing.T) {
	t.Parallel()

	t.Run("description wins", func(t *testing.T) {
		t.Parallel()
		event := forkEvent(state.StatusFiring)
		event.Alert.Annotations = map[string]string{
			"description": "the description",
			"summary":     "the summary",
		}
		decoded := decodeForkArray(t, []state.Event{event})
		if got := decoded[0]["description"]; got != "the description" {
			t.Errorf("description = %v, want the description annotation", got)
		}
		annotations := stringMap(decoded[0]["annotations"])
		if _, present := annotations["description"]; present {
			t.Errorf("annotations = %v, want the popped description gone", annotations)
		}
		if annotations["summary"] != "the summary" {
			t.Errorf("annotations = %v, want summary kept", annotations)
		}
	})

	t.Run("empty description falls to summary", func(t *testing.T) {
		t.Parallel()
		event := forkEvent(state.StatusFiring)
		event.Alert.Annotations = map[string]string{
			"description": "",
			"summary":     "the summary",
		}
		decoded := decodeForkArray(t, []state.Event{event})
		if got := decoded[0]["description"]; got != "the summary" {
			t.Errorf("description = %v, want the summary annotation", got)
		}
	})

	t.Run("no annotations fall to the id", func(t *testing.T) {
		t.Parallel()
		event := forkEvent(state.StatusFiring)
		event.Alert.Annotations = nil
		decoded := decodeForkArray(t, []state.Event{event})
		if got := decoded[0]["description"]; got != "DiskPressure" {
			t.Errorf("description = %v, want the id", got)
		}
		if got := stringMap(decoded[0]["annotations"]); len(got) != 0 {
			t.Errorf("annotations = %v, want an empty object", got)
		}
	})

	t.Run("capital Description stays lowercased", func(t *testing.T) {
		t.Parallel()
		event := forkEvent(state.StatusFiring)
		event.Alert.Annotations = map[string]string{
			"Description": "capital",
			"summary":     "small",
		}
		decoded := decodeForkArray(t, []state.Event{event})
		if got := decoded[0]["description"]; got != "small" {
			t.Errorf("description = %v, want the summary fallback (the pop is case-sensitive)", got)
		}
		annotations := stringMap(decoded[0]["annotations"])
		if annotations["description"] != "capital" {
			t.Errorf("annotations = %v, want the lowercased Description key kept", annotations)
		}
	})
}

// TestBuildForkRandomIDWithoutAlertname checks the formatter behavior when
// no alertname exists: id and name become a random UUID v4 per event, and
// the description (no annotations) falls back to that id.
func TestBuildForkRandomIDWithoutAlertname(t *testing.T) {
	t.Parallel()
	event := forkEvent(state.StatusFiring)
	event.Alert.Labels = map[string]string{"severity": "info"}
	event.Alert.Annotations = nil
	first := decodeForkArray(t, []state.Event{event})
	second := decodeForkArray(t, []state.Event{event})
	for i, dto := range [][]map[string]any{first, second} {
		id := dto[0]["id"].(string)
		if !forkUUIDPattern.MatchString(id) {
			t.Errorf("batch %d: id = %q, want a UUID v4", i, id)
		}
		if dto[0]["name"] != id {
			t.Errorf("batch %d: name = %v, want the id %q", i, dto[0]["name"], id)
		}
		if dto[0]["description"] != id {
			t.Errorf("batch %d: description = %v, want the id %q", i, dto[0]["description"], id)
		}
	}
	if first[0]["id"] == second[0]["id"] {
		t.Errorf("id = %q twice, want a fresh UUID per event", first[0]["id"])
	}
}

// TestBuildForkEmptyBatchIsRejected checks the empty batch contract.
func TestBuildForkEmptyBatchIsRejected(t *testing.T) {
	t.Parallel()
	if body, err := BuildFork(nil); err == nil {
		t.Fatalf("BuildFork(nil) succeeded with %s, want an error", body)
	}
	if body, err := BuildFork([]state.Event{}); err == nil {
		t.Fatalf("BuildFork(empty) succeeded with %s, want an error", body)
	}
}

// TestBuildForkOrderPreserved checks that the DTO order follows the event
// order (FR-P7).
func TestBuildForkOrderPreserved(t *testing.T) {
	t.Parallel()
	first := forkEvent(state.StatusFiring)
	first.Alert.Labels["alertname"] = "FirstAlert"
	second := forkEvent(state.StatusResolved)
	second.Alert.Labels["alertname"] = "SecondAlert"
	second.Alert.EndsAt = conformanceDetectedAt
	decoded := decodeForkArray(t, []state.Event{first, second})
	if len(decoded) != 2 {
		t.Fatalf("DTOs = %d, want 2", len(decoded))
	}
	if decoded[0]["id"] != "FirstAlert" || decoded[0]["status"] != state.StatusFiring {
		t.Errorf("first DTO = %v/%v, want the firing FirstAlert", decoded[0]["id"], decoded[0]["status"])
	}
	if decoded[1]["id"] != "SecondAlert" || decoded[1]["status"] != state.StatusResolved {
		t.Errorf("second DTO = %v/%v, want the resolved SecondAlert", decoded[1]["id"], decoded[1]["status"])
	}
}

// TestBuildForkLowercaseCollisionIsDeterministic pins the winner rule for
// final labels that collide after lowercasing: the configured Team and the
// Alertmanager team are two valid, distinct Prometheus labels, and before
// the ordering their collapse depended on Go's randomized map iteration (a
// different attribute value on every run). lowerKeys applies the keys in
// sorted order, so the key that sorts LAST in byte order wins its value:
// "team" beats "Team" and the Alertmanager value survives. The fork
// collapses the same collision into one DTO key as well.
func TestBuildForkLowercaseCollisionIsDeterministic(t *testing.T) {
	t.Parallel()
	build := func() []state.Event {
		event := forkEvent(state.StatusFiring)
		event.Alert.Labels = map[string]string{
			"alertname": "CollisionOrder",
			"team":      "alertmanager",
			"Team":      "configured",
		}
		return []state.Event{event}
	}
	first, err := BuildFork(build())
	if err != nil {
		t.Fatalf("BuildFork: %v", err)
	}
	// Go randomizes the map iteration order on every run, so the repeats
	// traverse both colliding orders: a random winner would render
	// different bytes here.
	for i := 0; i < 100; i++ {
		again, err := BuildFork(build())
		if err != nil {
			t.Fatalf("BuildFork run %d: %v", i, err)
		}
		if string(first) != string(again) {
			t.Fatalf("payload changed across runs:\n%s\n%s", first, again)
		}
	}
	decoded := decodeForkArray(t, build())
	if got := stringMap(decoded[0]["labels"])["team"]; got != "alertmanager" {
		t.Errorf("labels[team] = %q, want the value of the key that sorts last in byte order", got)
	}
	if got := decoded[0]["team"]; got != "alertmanager" {
		t.Errorf("top-level team = %v, want the value of the key that sorts last in byte order", got)
	}

	// The same collapse through the real configured-labels flow: the merger
	// adds Team next to the alert's own team, and the winner is the same
	// documented one.
	merger, err := labels.NewMerger(labels.Config{Labels: map[string]string{"Team": "configured"}}, slog.New(&recordLog{}))
	if err != nil {
		t.Fatalf("NewMerger: %v", err)
	}
	alert := forkEvent(state.StatusFiring).Alert
	alert.Labels = map[string]string{"alertname": "CollisionOrder", "team": "alertmanager"}
	decorated := merger.Apply("billing", alert)
	merged := decodeForkArray(t, []state.Event{
		{Status: state.StatusFiring, Alert: decorated, DetectedAt: conformanceDetectedAt},
	})
	if got := stringMap(merged[0]["labels"])["team"]; got != "alertmanager" {
		t.Errorf("merged labels[team] = %q, want the documented winner", got)
	}
	if got := merged[0]["team"]; got != "alertmanager" {
		t.Errorf("merged top-level team = %v, want the documented winner", got)
	}
}

// TestBuildForkDeterministic checks that the same events render to the same
// bytes on every run: fixed struct order, sorted extras, sorted map keys.
func TestBuildForkDeterministic(t *testing.T) {
	t.Parallel()
	events := []state.Event{
		forkEvent(state.StatusFiring),
		func() state.Event {
			e := forkEvent(state.StatusSuppressed)
			e.Alert.Labels["Team"] = "infra"
			e.Alert.SourceLabels = map[string]string{"alertname": "DiskPressure", "Team": "infra"}
			e.Alert.Status.SilencedBy = []string{"s-1"}
			return e
		}(),
	}
	first, err := BuildFork(events)
	if err != nil {
		t.Fatalf("BuildFork: %v", err)
	}
	for i := 0; i < 20; i++ {
		again, err := BuildFork(events)
		if err != nil {
			t.Fatalf("BuildFork run %d: %v", i, err)
		}
		if string(first) != string(again) {
			t.Fatalf("payload changed across runs:\n%s\n%s", first, again)
		}
	}
	// The suppressed alert must keep the suppressed status verbatim and the
	// mixed-case label must appear as the lowercased top-level attribute.
	if !strings.Contains(string(first), `"status":"suppressed"`) {
		t.Errorf("payload %s must carry the suppressed status", first)
	}
	if !strings.Contains(string(first), `"team":"infra"`) {
		t.Errorf("payload %s must carry the lowercased team attribute", first)
	}
}

// TestBuildForkSeverityTable pins the severity table on the final label
// value, unknown values defaulting to info.
func TestBuildForkSeverityTable(t *testing.T) {
	t.Parallel()
	cases := []struct {
		label string
		want  string
	}{
		{"critical", "critical"},
		{"error", "high"},
		{"high", "high"},
		{"warning", "warning"},
		{"medium", "warning"},
		{"info", "info"},
		{"low", "low"},
		{"banana", "info"},
		{"", "info"},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("severity=%q", tc.label), func(t *testing.T) {
			t.Parallel()
			event := forkEvent(state.StatusFiring)
			if tc.label == "" {
				delete(event.Alert.Labels, "severity")
			} else {
				event.Alert.Labels["severity"] = tc.label
			}
			decoded := decodeForkArray(t, []state.Event{event})
			if got := decoded[0]["severity"]; got != tc.want {
				t.Errorf("severity = %v, want %q", got, tc.want)
			}
		})
	}
}

// routeSender records the deliveries per sender method, so the route tests
// can tell SendPrometheusEvent from SendGenericEvent and read the bodies.
type routeSender struct {
	prometheus int
	generic    int
	bodies     []string
}

func (s *routeSender) SendPrometheusEvent(_ context.Context, _ keep.Provider, body []byte) error {
	s.prometheus++
	s.bodies = append(s.bodies, string(body))
	return nil
}

func (s *routeSender) SendGenericEvent(_ context.Context, _ keep.Provider, body []byte) error {
	s.generic++
	s.bodies = append(s.bodies, string(body))
	return nil
}

// forkRouteConfig builds a one-target configuration in the given mode.
func forkRouteConfig(mode string) *config.Config {
	cfg := testConfig("http://keep.example:8080", 10, "billing")
	cfg.Mode = mode
	cfg.Targets[0].Keep = config.TargetKeep{ProviderID: "prov-fork", ProviderName: "Prometheus Prod"}
	return cfg
}

// TestNewRoutesDeliveryByMode checks the route selection of New: classic
// sends BuildClassic payloads through SendPrometheusEvent, fork sends
// BuildFork payloads through SendGenericEvent.
func TestNewRoutesDeliveryByMode(t *testing.T) {
	t.Parallel()

	t.Run("classic uses the webhook route", func(t *testing.T) {
		t.Parallel()
		sender := &routeSender{}
		d, _ := newDispatcher(t, Options{
			Config:    forkRouteConfig(state.ModeClassic),
			NewSender: func(config.Target) (Sender, error) { return sender, nil },
		})
		d.Start()
		t.Cleanup(cleanupShutdown(d))
		if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1")) {
			t.Fatal("enqueue failed")
		}
		waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 1 })
		if sender.prometheus != 1 || sender.generic != 0 {
			t.Errorf("prometheus = %d, generic = %d, want 1 and 0", sender.prometheus, sender.generic)
		}
		// The recorded call carries a webhook body, not a DTO array.
		if len(sender.bodies) != 1 {
			t.Fatalf("recorded bodies = %d, want 1", len(sender.bodies))
		}
		body := sender.bodies[0]
		if !strings.Contains(body, `"alerts":`) || strings.Contains(body, `"sourceLabels":`) {
			t.Errorf("classic body %s is not a webhook payload", body)
		}
	})

	t.Run("fork uses the generic route", func(t *testing.T) {
		t.Parallel()
		sender := &routeSender{}
		d, _ := newDispatcher(t, Options{
			Config:    forkRouteConfig(state.ModeFork),
			NewSender: func(config.Target) (Sender, error) { return sender, nil },
		})
		d.Start()
		t.Cleanup(cleanupShutdown(d))
		if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1")) {
			t.Fatal("enqueue failed")
		}
		waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 1 })
		if sender.generic != 1 || sender.prometheus != 0 {
			t.Errorf("generic = %d, prometheus = %d, want 1 and 0", sender.generic, sender.prometheus)
		}
		// The recorded call carries a DTO array body, not a webhook message.
		if len(sender.bodies) != 1 {
			t.Fatalf("recorded bodies = %d, want 1", len(sender.bodies))
		}
		body := sender.bodies[0]
		if !strings.Contains(body, `"sourceLabels":`) || strings.Contains(body, `"alerts":`) {
			t.Errorf("fork body %s is not a DTO array", body)
		}
	})

	t.Run("unknown mode is rejected", func(t *testing.T) {
		t.Parallel()
		if _, err := New(Options{Config: forkRouteConfig("mirror")}); err == nil {
			t.Fatal("New accepted an unknown relay mode")
		} else if !strings.Contains(err.Error(), "unknown relay mode") {
			t.Errorf("err = %v, want it to name the mode problem", err)
		}
	})
}

// TestBuildOverrideKeepsRouteBoundToMode pins that Options.Build replaces
// the builder only: the sender method stays the one the mode selected.
func TestBuildOverrideKeepsRouteBoundToMode(t *testing.T) {
	t.Parallel()
	sender := &routeSender{}
	const override = `{"custom":"payload"}`
	d, _ := newDispatcher(t, Options{
		Config: forkRouteConfig(state.ModeFork),
		Build: func([]state.Event) ([]byte, error) {
			return []byte(override), nil
		},
		NewSender: func(config.Target) (Sender, error) { return sender, nil },
	})
	d.Start()
	t.Cleanup(cleanupShutdown(d))
	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1")) {
		t.Fatal("enqueue failed")
	}
	waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 1 })
	if sender.generic != 1 || sender.prometheus != 0 {
		t.Errorf("generic = %d, prometheus = %d, want the override sent through the fork route", sender.generic, sender.prometheus)
	}
}
