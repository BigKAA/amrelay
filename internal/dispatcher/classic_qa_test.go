// QA tests pinning the rendered payload against the Keep classic ingestion
// contract (FR-C2): the closed top-level and per-alert key sets, JSON object
// labels and annotations for every alert, the closed per-alert status set and
// RFC3339 timestamps. Keep spreads every unknown key into its AlertDto, so an
// extra field would corrupt the formatted alert, and null or absent
// labels/annotations break its pop.
package dispatcher

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/state"
)

// alertKeys is the closed set of keys one alert entry may carry. startsAt and
// endsAt are omitted when zero, so their absence is fine; anything outside
// the set is not.
var alertKeys = map[string]bool{
	"status":       true,
	"labels":       true,
	"annotations":  true,
	"startsAt":     true,
	"endsAt":       true,
	"generatorURL": true,
	"fingerprint":  true,
}

// messageKeys is the closed set of top-level webhook keys.
var messageKeys = map[string]bool{
	"version": true,
	"status":  true,
	"alerts":  true,
}

// TestQAPayloadContractAgainstKeep decodes a mixed batch (nil maps, empty
// maps, zero and present times, suppressed status) and checks every alert
// against the contract: closed key set, object labels and annotations, the
// firing/resolved status closed set and RFC3339 timestamps.
func TestQAPayloadContractAgainstKeep(t *testing.T) {
	t.Parallel()

	full := firingEvent()

	noMaps := firingEvent()
	noMaps.Alert.Labels = nil
	noMaps.Alert.Annotations = nil
	noMaps.Alert.GeneratorURL = ""
	noMaps.Alert.StartsAt = time.Time{}
	noMaps.Alert.EndsAt = time.Time{}
	noMaps.Alert.Fingerprint = "fp-contract-nomaps"

	resolved := resolvedEvent()
	resolved.Alert.Labels = nil
	resolved.Alert.Annotations = map[string]string{}
	resolved.Alert.Fingerprint = "fp-contract-resolved"

	suppressed := firingEvent()
	suppressed.Status = state.StatusSuppressed
	suppressed.Alert.Fingerprint = "fp-contract-suppressed"

	events := []state.Event{full, noMaps, resolved, suppressed}
	body, err := BuildClassic(events)
	if err != nil {
		t.Fatalf("BuildClassic: %v", err)
	}

	// A valid payload never carries the null literal: labels and annotations
	// render as objects, times as strings.
	if strings.Contains(string(body), "null") {
		t.Errorf("payload carries the null literal:\n%s", body)
	}

	var decoded map[string]any
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("decode payload: %v\nbody: %s", err, body)
	}

	// The top-level key set is closed: an extra field would spread into
	// Keep's alert formatting or confuse its parser.
	for key := range decoded {
		if !messageKeys[key] {
			t.Errorf("unexpected top-level key %q in the payload", key)
		}
	}
	if len(decoded) != len(messageKeys) {
		t.Errorf("top-level keys = %d, want exactly %v", len(decoded), messageKeys)
	}
	if decoded["version"] != "4" {
		t.Errorf("version = %v, want \"4\"", decoded["version"])
	}

	status, _ := decoded["status"].(string)
	if status != state.StatusFiring && status != state.StatusResolved {
		t.Errorf("top-level status = %q, want firing or resolved", status)
	}

	alerts, ok := decoded["alerts"].([]any)
	if !ok {
		t.Fatalf("alerts = %v, want an array", decoded["alerts"])
	}
	if len(alerts) != len(events) {
		t.Fatalf("alerts = %d, want %d", len(alerts), len(events))
	}

	for i, raw := range alerts {
		alert, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("alerts[%d] is not an object: %v", i, raw)
		}
		for key := range alert {
			if !alertKeys[key] {
				t.Errorf("alerts[%d] carries the unexpected key %q", i, key)
			}
		}

		alertStatus, _ := alert["status"].(string)
		if alertStatus != state.StatusFiring && alertStatus != state.StatusResolved {
			t.Errorf("alerts[%d].status = %q, want exactly firing or resolved", i, alertStatus)
		}

		// labels and annotations must be present JSON objects for every
		// alert, including the ones built from nil maps.
		for _, key := range []string{"labels", "annotations"} {
			value, present := alert[key]
			if !present {
				t.Errorf("alerts[%d] misses the %q key", i, key)
				continue
			}
			if _, isObject := value.(map[string]any); !isObject {
				t.Errorf("alerts[%d].%s = %v, want a JSON object", i, key, value)
			}
		}

		// Present timestamps must parse as RFC3339.
		for _, key := range []string{"startsAt", "endsAt"} {
			value, present := alert[key]
			if !present {
				continue
			}
			text, isString := value.(string)
			if !isString {
				t.Errorf("alerts[%d].%s = %v, want an RFC3339 string", i, key, value)
				continue
			}
			if _, err := time.Parse(time.RFC3339, text); err != nil {
				t.Errorf("alerts[%d].%s = %q does not parse as RFC3339: %v", i, key, text, err)
			}
		}
	}

	// Spot checks: the per-alert statuses follow the event statuses.
	wantStatuses := []string{
		state.StatusFiring,   // full firing event
		state.StatusFiring,   // nil maps event
		state.StatusResolved, // resolved event
		state.StatusFiring,   // suppressed maps to firing
	}
	for i, want := range wantStatuses {
		alert := alerts[i].(map[string]any)
		if got := alert["status"]; got != want {
			t.Errorf("alerts[%d].status = %v, want %q", i, got, want)
		}
	}
	// The resolved alert carries endsAt (the detection time); the zero-time
	// alert omits both timestamp keys.
	if _, present := alerts[2].(map[string]any)["endsAt"]; !present {
		t.Error("the resolved alert misses endsAt, want the detection time")
	}
	for _, key := range []string{"startsAt", "endsAt"} {
		if _, present := alerts[1].(map[string]any)[key]; present {
			t.Errorf("the zero-time alert carries %s, want it omitted", key)
		}
	}
}
