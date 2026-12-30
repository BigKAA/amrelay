// QA tests for the fork DTO builder edge cases the fixtures do not cover:
// label keys that collide with DTO field names, the source fields under the
// real label merge policies and the SHA-256 fingerprint fallback, the
// environment pop semantics, the case sensitivity of the severity value, the
// resolved status after a silence, and determinism with random UUID ids.
// The fixture conformance (fork_test.go) stays the formatter ground truth;
// these tests pin the behavior the formatter fixtures cannot express.
package dispatcher

import (
	"encoding/json"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/labels"
	"github.com/BigKAA/amrelay/internal/state"
)

// qaForkFixedKeys is the closed set of fixed DTO keys BuildFork renders
// before the appended label attributes (forkAlert fields plus lastReceived).
// Every decoded key outside the set is a top-level label attribute.
var qaForkFixedKeys = map[string]bool{
	"id": true, "name": true, "status": true, "severity": true,
	"lastReceived": true, "environment": true, "service": true,
	"source": true, "labels": true, "annotations": true,
	"description": true, "payload": true, "fingerprint": true,
	"sourceLabels": true, "sourceFingerprint": true, "generatorURL": true,
	"startsAt": true, "endsAt": true, "value": true, "instance": true,
	"job": true,
}

// qaForkExtras returns the appended top-level label attributes of one
// decoded DTO (every key outside the fixed set).
func qaForkExtras(t *testing.T, dto map[string]any) map[string]any {
	t.Helper()
	extras := make(map[string]any)
	for key, value := range dto {
		if !qaForkFixedKeys[key] {
			extras[key] = value
		}
	}
	return extras
}

// qaCollisionEvent builds one firing event whose labels carry the given
// colliding key, with a fixed fingerprint and start time.
func qaCollisionEvent(key, value string) state.Event {
	return state.Event{
		Status: state.StatusFiring,
		Alert: alertmanager.Alert{
			Labels: map[string]string{
				"alertname": "CollisionProbe",
				key:         value,
			},
			Annotations: map[string]string{"summary": "probe"},
			StartsAt:    testStart,
			Fingerprint: "fp-collision-probe",
		},
		DetectedAt: conformanceDetectedAt,
	}
}

// TestQAForkReservedLabelKeysNeverCollide pins the collision behavior for
// label keys that name DTO fields: a top-level label attribute must never
// overwrite a computed field, and a reserved or fixed-field name must not
// appear among the appended attributes. The fork formatter's setattr loop
// skips a label whose runtime attribute is not None; for every key here
// that holds (always-set model fields, or values the formatter and its
// validators always provide), so amrelay matches the formatter. Label keys
// the fork DOES add as extras - lowercased forms like lastreceived or
// sourcelabels that never match a camelCase attribute - are pinned by the
// fixture collision cases (fork_test.go) instead.
//
// Recorded divergence (deliberate, pinned in its own subtest below): the
// label "fingerprint" with NO fingerprint on the alert - the fork's
// fingerprint validator computes a sha256 when the alert carries none, so
// the fork skips the label and serializes the computed fingerprint into the
// field; amrelay keeps the field null and drops the attribute. The label
// handling matches; the field value deliberately does not.
func TestQAForkReservedLabelKeysNeverCollide(t *testing.T) {
	t.Parallel()
	cases := []struct {
		key   string
		value string
	}{
		{"status", "qa-status-value"},
		{"id", "qa-id-value"},
		{"name", "qa-name-value"},
		{"labels", "qa-labels-value"},
		{"payload", "qa-payload-value"},
		{"severity", "qa-severity-value"},
		{"source", "qa-source-value"},
		{"fingerprint", "qa-fingerprint-value"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.key, func(t *testing.T) {
			t.Parallel()
			event := qaCollisionEvent(tc.key, tc.value)
			decoded := decodeForkArray(t, []state.Event{event})
			if len(decoded) != 1 {
				t.Fatalf("DTOs = %d, want 1", len(decoded))
			}
			dto := decoded[0]

			// alertname is the only legitimate top-level attribute of these
			// events; every reserved name must be absent from the extras.
			extras := qaForkExtras(t, dto)
			if len(extras) != 1 || extras["alertname"] != "CollisionProbe" {
				t.Errorf("reserved label %q produced unexpected top-level attributes %v, want only alertname", tc.key, extras)
			}

			// The labels object always carries the label itself (only
			// environment is popped).
			labelsObject := stringMap(dto["labels"])
			if got := labelsObject[strings.ToLower(tc.key)]; got != tc.value {
				t.Errorf("labels[%q] = %q, want the label value %q", strings.ToLower(tc.key), got, tc.value)
			}

			// The computed field keeps its value, never the label value.
			switch strings.ToLower(tc.key) {
			case "status":
				if dto["status"] != state.StatusFiring {
					t.Errorf("status = %v, want the event status firing", dto["status"])
				}
			case "id", "name":
				if dto["id"] != "CollisionProbe" || dto["name"] != "CollisionProbe" {
					t.Errorf("id/name = %v/%v, want the alertname", dto["id"], dto["name"])
				}
			case "severity":
				if dto["severity"] != forkSeverityInfo {
					t.Errorf("severity = %v, want the table default %q for the unknown label value", dto["severity"], forkSeverityInfo)
				}
			case "source":
				source, _ := dto["source"].([]any)
				if len(source) != 1 || source[0] != "prometheus" {
					t.Errorf("source = %v, want [prometheus]", dto["source"])
				}
			case "fingerprint":
				if dto["fingerprint"] != "fp-collision-probe" {
					t.Errorf("fingerprint = %v, want the alert fingerprint", dto["fingerprint"])
				}
			case "payload":
				payload, ok := dto["payload"].(map[string]any)
				if !ok {
					t.Fatalf("payload = %v, want an object", dto["payload"])
				}
				for key := range payload {
					if key != "startsAt" && key != "endsAt" && key != "generatorURL" {
						t.Errorf("payload carries the unexpected key %q for a firing event", key)
					}
				}
				if got := payload["startsAt"]; got != testStart.Format(time.RFC3339) {
					t.Errorf("payload.startsAt = %v, want %s", got, testStart.Format(time.RFC3339))
				}
			}
		})
	}

	t.Run("fingerprint label without an alert fingerprint stays null", func(t *testing.T) {
		t.Parallel()
		event := qaCollisionEvent("fingerprint", "qa-fingerprint-value")
		event.Alert.Fingerprint = ""
		decoded := decodeForkArray(t, []state.Event{event})
		dto := decoded[0]
		extras := qaForkExtras(t, dto)
		if len(extras) != 1 || extras["alertname"] != "CollisionProbe" {
			t.Errorf("the fingerprint label leaked into a top-level attribute: %v", extras)
		}
		if got := dto["fingerprint"]; got != nil {
			// The fork's fingerprint validator computes a sha256 from the
			// alert name when the alert carries none, so the fork serializes
			// that computed value into the field; amrelay keeps the field
			// null. A fork change that starts to serialize the label value
			// here must be noticed.
			t.Errorf("fingerprint = %v, want null without an alert fingerprint", got)
		}
	})
}

// TestQAForkSourceFieldsUnderMergePolicies drives the real labels.Merger
// (override and keep policies) into BuildFork and pins FR-F3: sourceLabels
// and sourceFingerprint always carry the untouched Alertmanager values, the
// DTO fields carry the final ones.
func TestQAForkSourceFieldsUnderMergePolicies(t *testing.T) {
	t.Parallel()
	original := map[string]string{
		"alertname": "DiskPressure",
		"instance":  "node-1",
		"Team":      "infra",
		"severity":  "warning",
	}
	configured := map[string]string{
		"environment": "prod",
		"severity":    "critical", // conflicts with the alert value
	}

	build := func(t *testing.T, conflict string, fingerprint string) map[string]any {
		t.Helper()
		merger, err := labels.NewMerger(labels.Config{Labels: configured, Conflict: conflict}, slog.New(&recordLog{}))
		if err != nil {
			t.Fatalf("NewMerger: %v", err)
		}
		alert := alertmanager.Alert{
			Labels:      mapCopy(original),
			Annotations: map[string]string{"summary": "disk pressure"},
			StartsAt:    testStart,
			Fingerprint: fingerprint,
		}
		decorated := merger.Apply("billing", alert)
		decoded := decodeForkArray(t, []state.Event{
			{Status: state.StatusFiring, Alert: decorated, DetectedAt: conformanceDetectedAt},
		})
		return decoded[0]
	}

	assertPristineSource := func(t *testing.T, dto map[string]any) {
		t.Helper()
		sourceLabels := stringMap(dto["sourceLabels"])
		if len(sourceLabels) != len(original) {
			t.Fatalf("sourceLabels = %v, want the pristine %v", sourceLabels, original)
		}
		for key, value := range original {
			if sourceLabels[key] != value {
				t.Errorf("sourceLabels[%q] = %q, want the original %q (original case kept)", key, sourceLabels[key], value)
			}
		}
		if got := dto["sourceFingerprint"]; got != "am-fp-1" {
			t.Errorf("sourceFingerprint = %v, want the Alertmanager fingerprint", got)
		}
	}

	t.Run("override replaces the conflict, source stays pristine", func(t *testing.T) {
		t.Parallel()
		dto := build(t, labels.ConflictOverride, "am-fp-1")
		assertPristineSource(t, dto)
		if got := dto["severity"]; got != forkSeverityCritical {
			t.Errorf("severity = %v, want critical from the override policy", got)
		}
		if got := dto["environment"]; got != "prod" {
			t.Errorf("environment = %v, want prod", got)
		}
		labelsObject := stringMap(dto["labels"])
		if labelsObject["severity"] != forkSeverityCritical || labelsObject["team"] != "infra" {
			t.Errorf("labels = %v, want the final label set lowercased", labelsObject)
		}
		if _, leaked := labelsObject["environment"]; leaked {
			t.Errorf("labels = %v carries the popped environment", labelsObject)
		}
	})

	t.Run("keep preserves the alertmanager value, source stays pristine", func(t *testing.T) {
		t.Parallel()
		dto := build(t, labels.ConflictKeep, "am-fp-1")
		assertPristineSource(t, dto)
		if got := dto["severity"]; got != forkSeverityWarning {
			t.Errorf("severity = %v, want warning kept by the keep policy", got)
		}
		labelsObject := stringMap(dto["labels"])
		if labelsObject["severity"] != forkSeverityWarning {
			t.Errorf("labels[severity] = %v, want the kept warning", labelsObject["severity"])
		}
	})

	t.Run("sha-256 fallback fingerprints the relayed identity", func(t *testing.T) {
		t.Parallel()
		// No Alertmanager fingerprint at all: the merger computes the
		// relayed SHA-256 fingerprint and leaves SourceFingerprint empty.
		// The DTO then renders the relayed fingerprint for BOTH fields:
		// sourceFingerprint falls back to the relayed one because the alert
		// has no original to report. Pinned as built; a null
		// sourceFingerprint would lose the linkage the fork UI needs.
		dto := build(t, labels.ConflictOverride, "")
		relayed := labels.Fingerprint("billing", func() map[string]string {
			final := mapCopy(original)
			final["environment"] = "prod"
			final["severity"] = "critical"
			return final
		}())
		if got := dto["fingerprint"]; got != relayed {
			t.Errorf("fingerprint = %v, want the relayed SHA-256 %q", got, relayed)
		}
		if got := dto["sourceFingerprint"]; got != relayed {
			t.Errorf("sourceFingerprint = %v, want the relayed fingerprint fallback %q", got, relayed)
		}
	})

	t.Run("undecorated alert keeps the original case in sourceLabels", func(t *testing.T) {
		t.Parallel()
		alert := alertmanager.Alert{
			Labels:      mapCopy(original),
			Annotations: map[string]string{"summary": "disk pressure"},
			StartsAt:    testStart,
			Fingerprint: "am-fp-2",
		}
		decoded := decodeForkArray(t, []state.Event{
			{Status: state.StatusFiring, Alert: alert, DetectedAt: conformanceDetectedAt},
		})
		dto := decoded[0]
		// sourceLabels equals labels modulo the case: the keys keep the
		// original case, the labels object is lowercased.
		sourceLabels := stringMap(dto["sourceLabels"])
		if _, mixed := sourceLabels["Team"]; !mixed {
			t.Errorf("sourceLabels = %v, want the original case preserved", sourceLabels)
		}
		labelsObject := stringMap(dto["labels"])
		if _, lowered := labelsObject["team"]; !lowered {
			t.Errorf("labels = %v, want the lowercased keys", labelsObject)
		}
		for key, value := range sourceLabels {
			if labelsObject[strings.ToLower(key)] != value {
				t.Errorf("labels[%s] = %v, want the sourceLabels value %q of %q", strings.ToLower(key), labelsObject[strings.ToLower(key)], value, key)
			}
		}
		if len(sourceLabels) != len(labelsObject) {
			t.Errorf("sourceLabels has %d keys, labels has %d, want the same set", len(sourceLabels), len(labelsObject))
		}
	})
}

// TestQAForkDecoratedAlertWithoutOriginalLabelsRendersEmptySource drives the
// labels.Merger over an alert that carries NO labels at all (a nil
// Alertmanager label map) and pins FR-F3 at the DTO boundary: sourceLabels
// renders an empty object - never the configured labels, which would leak
// into the fork's silence matchers.
func TestQAForkDecoratedAlertWithoutOriginalLabelsRendersEmptySource(t *testing.T) {
	t.Parallel()
	merger, err := labels.NewMerger(labels.Config{
		Labels: map[string]string{"environment": "prod", "team": "billing"},
	}, slog.New(&recordLog{}))
	if err != nil {
		t.Fatalf("NewMerger: %v", err)
	}
	decorated := merger.Apply("billing", alertmanager.Alert{Fingerprint: "am-fp-nil"})
	if decorated.SourceLabels == nil {
		t.Fatalf("the merger left SourceLabels nil for a nil original label map")
	}
	decoded := decodeForkArray(t, []state.Event{
		{Status: state.StatusFiring, Alert: decorated, DetectedAt: conformanceDetectedAt},
	})
	dto := decoded[0]
	sourceLabels := stringMap(dto["sourceLabels"])
	if len(sourceLabels) != 0 {
		t.Errorf("sourceLabels = %v, want an empty object, never the configured labels", sourceLabels)
	}
	labelsObject := stringMap(dto["labels"])
	if labelsObject["team"] != "billing" {
		t.Errorf("labels = %v, want the configured final labels", labelsObject)
	}
	if _, present := labelsObject["environment"]; present {
		t.Errorf("labels = %v carries the popped environment", labelsObject)
	}
	// environment is popped into its DTO field, not left in the labels.
	if got := dto["environment"]; got != "prod" {
		t.Errorf("environment = %v, want prod from the configured label", got)
	}
	if got := dto["sourceFingerprint"]; got != "am-fp-nil" {
		t.Errorf("sourceFingerprint = %v, want the Alertmanager fingerprint", got)
	}
}

// TestQAForkSuppressedThenResolvedDropsSilencedBy pins FR-F4 boundaries: the
// silencedBy list travels only with the suppressed status. A suppressed
// alert that resolves renders one resolved DTO without the silencedBy key,
// even though the tracker keeps the last status block on the alert.
func TestQAForkSuppressedThenResolvedDropsSilencedBy(t *testing.T) {
	t.Parallel()
	suppressed := forkEvent(state.StatusSuppressed)
	suppressed.Alert.Status.SilencedBy = []string{"silence-1"}

	resolved := suppressed
	resolved.Status = state.StatusResolved
	resolved.Alert.EndsAt = conformanceDetectedAt

	decoded := decodeForkArray(t, []state.Event{suppressed, resolved})
	if len(decoded) != 2 {
		t.Fatalf("DTOs = %d, want 2", len(decoded))
	}

	suppressedPayload, ok := decoded[0]["payload"].(map[string]any)
	if !ok {
		t.Fatalf("suppressed payload = %v, want an object", decoded[0]["payload"])
	}
	silencedBy, ok := suppressedPayload["silencedBy"].([]any)
	if !ok || len(silencedBy) != 1 || silencedBy[0] != "silence-1" {
		t.Errorf("suppressed payload.silencedBy = %v, want [silence-1]", suppressedPayload["silencedBy"])
	}

	resolvedPayload, ok := decoded[1]["payload"].(map[string]any)
	if !ok {
		t.Fatalf("resolved payload = %v, want an object", decoded[1]["payload"])
	}
	if _, present := resolvedPayload["silencedBy"]; present {
		t.Errorf("resolved payload carries silencedBy: %v", resolvedPayload)
	}
	if got := decoded[1]["status"]; got != state.StatusResolved {
		t.Errorf("resolved status = %v, want resolved", got)
	}
	if got := resolvedPayload["endsAt"]; got != conformanceDetectedAt.Format(time.RFC3339) {
		t.Errorf("resolved payload.endsAt = %v, want %s", got, conformanceDetectedAt.Format(time.RFC3339))
	}
}

// TestQAForkEnvironmentLabelContract pins the environment pop semantics:
// absent renders the unknown default and never leaves the key in the labels
// object, an empty value is kept verbatim (pop semantics), and a mixed-case
// key is popped through its lowercase form while sourceLabels keeps the
// original case.
func TestQAForkEnvironmentLabelContract(t *testing.T) {
	t.Parallel()

	build := func(t *testing.T, key, value string, decorated bool) map[string]any {
		t.Helper()
		alert := forkEvent(state.StatusFiring).Alert
		alert.Labels = map[string]string{"alertname": "EnvProbe"}
		if key != "" {
			alert.Labels[key] = value
		}
		if decorated {
			alert.SourceLabels = mapCopy(alert.Labels)
			alert.SourceFingerprint = "am-env-fp"
		}
		decoded := decodeForkArray(t, []state.Event{
			{Status: state.StatusFiring, Alert: alert, DetectedAt: conformanceDetectedAt},
		})
		return decoded[0]
	}

	assertNoEnvironmentKey := func(t *testing.T, dto map[string]any) {
		t.Helper()
		if _, present := stringMap(dto["labels"])["environment"]; present {
			t.Errorf("labels = %v still carries environment", dto["labels"])
		}
		if _, present := qaForkExtras(t, dto)["environment"]; present {
			t.Errorf("environment leaked into a top-level attribute: %v", dto)
		}
	}

	t.Run("absent renders unknown", func(t *testing.T) {
		t.Parallel()
		dto := build(t, "", "", false)
		if got := dto["environment"]; got != forkEnvironmentDefault {
			t.Errorf("environment = %v, want the default %q", got, forkEnvironmentDefault)
		}
		assertNoEnvironmentKey(t, dto)
	})

	t.Run("present is popped into the field", func(t *testing.T) {
		t.Parallel()
		dto := build(t, "environment", "prod", false)
		if got := dto["environment"]; got != "prod" {
			t.Errorf("environment = %v, want prod", got)
		}
		assertNoEnvironmentKey(t, dto)
	})

	t.Run("empty value is kept verbatim", func(t *testing.T) {
		t.Parallel()
		dto := build(t, "environment", "", false)
		if got := dto["environment"]; got != "" {
			t.Errorf("environment = %v, want the empty value kept by the pop", got)
		}
		assertNoEnvironmentKey(t, dto)
	})

	t.Run("mixed-case key is popped and the source keeps it", func(t *testing.T) {
		t.Parallel()
		dto := build(t, "Environment", "staging", true)
		if got := dto["environment"]; got != "staging" {
			t.Errorf("environment = %v, want staging from the mixed-case label", got)
		}
		assertNoEnvironmentKey(t, dto)
		sourceLabels := stringMap(dto["sourceLabels"])
		if sourceLabels["Environment"] != "staging" {
			t.Errorf("sourceLabels = %v, want the original-case Environment label", sourceLabels)
		}
	})
}

// TestQAForkSeverityValueCaseIsSignificant pins that the severity lookup
// keys on the exact label value: only the lowercase table values map, every
// other spelling falls back to info, exactly like the fork's SEVERITIES_MAP.
func TestQAForkSeverityValueCaseIsSignificant(t *testing.T) {
	t.Parallel()
	cases := []struct {
		value string
		want  string
	}{
		{"Critical", forkSeverityInfo},
		{"CRITICAL", forkSeverityInfo},
		{"Warning", forkSeverityInfo},
		{"WARNING", forkSeverityInfo},
		{"High", forkSeverityInfo},
		{"Low", forkSeverityInfo},
		{"critical ", forkSeverityInfo},
		{" critical", forkSeverityInfo},
	}
	for _, tc := range cases {
		t.Run(tc.value, func(t *testing.T) {
			t.Parallel()
			event := forkEvent(state.StatusFiring)
			event.Alert.Labels["severity"] = tc.value
			decoded := decodeForkArray(t, []state.Event{event})
			if got := decoded[0]["severity"]; got != tc.want {
				t.Errorf("severity = %v, want %q for the label value %q", got, tc.want, tc.value)
			}
		})
	}
}

// TestQAForkDeterministicExceptUUIDIdentity pins the determinism contract
// for the batch that carries random UUID ids (no alertname): two renders of
// the same events differ ONLY in the id, name and description fields (the
// description falls back to the id), everything else is byte-identical.
func TestQAForkDeterministicExceptUUIDIdentity(t *testing.T) {
	t.Parallel()
	event := forkEvent(state.StatusFiring)
	event.Alert.Labels = map[string]string{"severity": "info", "instance": "uuid-1"}
	event.Alert.Annotations = nil

	first, err := BuildFork([]state.Event{event})
	if err != nil {
		t.Fatalf("BuildFork: %v", err)
	}
	second, err := BuildFork([]state.Event{event})
	if err != nil {
		t.Fatalf("BuildFork second run: %v", err)
	}

	decode := func(t *testing.T, body []byte) []map[string]any {
		t.Helper()
		var decoded []map[string]any
		if err := json.Unmarshal(body, &decoded); err != nil {
			t.Fatalf("decode payload %s: %v", body, err)
		}
		return decoded
	}
	firstDTOs := decode(t, first)
	secondDTOs := decode(t, second)

	// The identity fields differ per render.
	identity := func(dto map[string]any) string {
		return dto["id"].(string)
	}
	if identity(firstDTOs[0]) == identity(secondDTOs[0]) {
		t.Fatalf("id repeated across renders: %s", identity(firstDTOs[0]))
	}
	for i, dto := range firstDTOs {
		id := identity(dto)
		if !forkUUIDPattern.MatchString(id) {
			t.Errorf("DTO %d: id %q is not a UUID v4", i, id)
		}
		if dto["name"] != id || dto["description"] != id {
			t.Errorf("DTO %d: name/description must repeat the id, got %v/%v", i, dto["name"], dto["description"])
		}
	}

	// Everything else is identical: strip the identity fields and compare
	// the canonical re-rendering.
	stripIdentity := func(dtos []map[string]any) []byte {
		for _, dto := range dtos {
			delete(dto, "id")
			delete(dto, "name")
			delete(dto, "description")
		}
		raw, err := json.Marshal(dtos)
		if err != nil {
			t.Fatalf("re-render: %v", err)
		}
		return raw
	}
	if string(stripIdentity(firstDTOs)) != string(stripIdentity(secondDTOs)) {
		t.Errorf("payloads differ beyond the UUID identity:\n%s\n%s", first, second)
	}
}

// TestQAForkModeStatusesAndLogsStaySecretFree reruns the phase 4 secret
// sweep over the fork delivery route: the default Keep client posts the DTO
// array to /alerts/event and every failure kind - connection refused, 500
// with a secret body, 401, redirect, bad TLS, garbage accepted body - must
// keep the API key and the response body out of Statuses() and the captured
// dispatcher logs. The metrics expose counters and target names only, so
// they cannot carry either secret.
func TestQAForkModeStatusesAndLogsStaySecretFree(t *testing.T) {
	t.Parallel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	refusedAddr := ln.Addr().String()
	_ = ln.Close()

	server500 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, qaSecretBody, http.StatusInternalServerError)
	}))
	t.Cleanup(server500.Close)
	server401 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	t.Cleanup(server401.Close)
	redirectTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(redirectTarget.Close)
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, redirectTarget.URL+"/elsewhere", http.StatusFound)
	}))
	t.Cleanup(redirect.Close)
	badTLS := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	// The rejected client handshakes would log TLS errors through the
	// default ErrorLog on every retry; the rejections are the point of this
	// stub.
	badTLS.Config.ErrorLog = log.New(io.Discard, "", 0)
	t.Cleanup(badTLS.Close)
	garbage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("<html>qa-fork-secret-body-3312</html>"))
	}))
	t.Cleanup(garbage.Close)

	cases := []struct {
		name     string
		url      string
		wantSend bool // true: the batch must be delivered; false: a failure must surface
	}{
		{name: "connection refused", url: "http://" + refusedAddr, wantSend: false},
		{name: "http 500 with body", url: server500.URL, wantSend: false},
		{name: "http 401", url: server401.URL, wantSend: false},
		{name: "redirect", url: redirect.URL, wantSend: false},
		{name: "bad tls", url: badTLS.URL, wantSend: false},
		{name: "garbage accepted body", url: garbage.URL, wantSend: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := forkRouteConfig(state.ModeFork)
			cfg.Keep.URL = tc.url
			cfg.Keep.APIKey = qaAPIKey
			d, logs := newDispatcher(t, Options{
				Config:  cfg,
				Backoff: func(int) time.Duration { return 2 * time.Millisecond },
			})
			d.Start()
			t.Cleanup(cleanupShutdown(d))

			if !d.Enqueue("billing", batch(state.StatusFiring, "fp-fq1", "fp-fq2")) {
				t.Fatal("enqueue failed")
			}

			if tc.wantSend {
				waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 2 })
				s := findStatus(t, d.Statuses(), "billing")
				if s.LastError != "" {
					t.Errorf("last error = %q, want empty after a delivery", s.LastError)
				}
			} else {
				waitForStatus(t, d, "billing", func(s Status) bool { return s.LastError != "" })
			}

			for _, s := range d.Statuses() {
				if strings.Contains(s.LastError, qaAPIKey) {
					t.Errorf("Statuses() last error leaks the api key: %q", s.LastError)
				}
				if strings.Contains(s.LastError, qaSecretBody) {
					t.Errorf("Statuses() last error leaks the response body: %q", s.LastError)
				}
			}
			captured := qaRecordsText(logs)
			if strings.Contains(captured, qaAPIKey) {
				t.Errorf("dispatcher logs leak the api key:\n%s", captured)
			}
			if strings.Contains(captured, qaSecretBody) {
				t.Errorf("dispatcher logs leak the response body:\n%s", captured)
			}
		})
	}
}

// mapCopy returns a shallow copy of a string map.
func mapCopy(m map[string]string) map[string]string {
	out := make(map[string]string, len(m))
	for key, value := range m {
		out[key] = value
	}
	return out
}
