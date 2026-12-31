// Tests for the envelope answers and the read endpoints: the exact JSON
// shape of success and error answers, the targets list with its state
// derivation, and the alert snapshot of one target.
package silences

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/config"
)

// getJSON performs one request against the handler registered on its own
// mux (so path values resolve the way the API server resolves them) and
// returns the status, the headers and the decoded JSON body.
func getJSON(t *testing.T, h *Handler, method, path string, body string) (int, http.Header, map[string]any) {
	t.Helper()
	mux := http.NewServeMux()
	h.Register(mux)
	srv := newTestServer(t, mux)

	req, err := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, path, err)
	}
	return doJSON(t, req)
}

func TestEnvelopeShapes(t *testing.T) {
	h := newHarnessWithTargets(t, nil).h
	// Success: the exact envelope. The poller never ran, so targets are
	// unknown and lastPoll is omitted.
	code, header, body := getJSON(t, h, http.MethodGet, "/api/v1/targets", "")
	if code != http.StatusOK {
		t.Errorf("status = %d, want 200", code)
	}
	if got := header.Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", got)
	}
	if body["status"] != "success" {
		t.Errorf("status field = %v, want success", body["status"])
	}
	data, ok := body["data"].([]any)
	if !ok || len(data) != 1 {
		t.Fatalf("data = %v, want one target", body["data"])
	}

	// Error: the error envelope with the error type and no data field.
	code, _, body = getJSON(t, h, http.MethodGet, "/api/v1/targets/unknown/alerts", "")
	if code != http.StatusNotFound {
		t.Errorf("status = %d, want 404", code)
	}
	if body["status"] != "error" || body["errorType"] != errTypeNotFound {
		t.Errorf("envelope = %v, want the error envelope with errorType %q", body, errTypeNotFound)
	}
	if body["error"] == "" {
		t.Errorf("error text empty in %v", body)
	}
	if _, present := body["data"]; present {
		t.Errorf("the error envelope must not carry data: %v", body)
	}
}

func TestMethodNotAllowedAnswersEnvelope(t *testing.T) {
	h := newHarnessWithTargets(t, nil).h
	code, header, body := getJSON(t, h, http.MethodPost, "/api/v1/targets", "{}")
	if code != http.StatusMethodNotAllowed {
		t.Errorf("status = %d, want 405", code)
	}
	if got := header.Get("Allow"); got != http.MethodGet {
		t.Errorf("Allow = %q, want GET", got)
	}
	if body["errorType"] != errTypeMethodNotAllowed {
		t.Errorf("errorType = %v, want %q", body["errorType"], errTypeMethodNotAllowed)
	}
}

func TestTargetsBeforeFirstPoll(t *testing.T) {
	h := newHarnessWithTargets(t, nil).h
	code, _, body := getJSON(t, h, http.MethodGet, "/api/v1/targets", "")
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	data, _ := body["data"].([]any)
	if len(data) != 1 {
		t.Fatalf("data = %v, want one target", body["data"])
	}
	target := data[0].(map[string]any)
	if target["name"] != "billing" || target["state"] != targetStateUnknown {
		t.Errorf("target = %v, want billing in state unknown", target)
	}
	if _, present := target["lastPoll"]; present {
		t.Errorf("lastPoll present before the first poll: %v", target)
	}
	urls, _ := target["urls"].([]any)
	if len(urls) != 1 {
		t.Fatalf("urls = %v, want one entry", target["urls"])
	}
	entry := urls[0].(map[string]any)
	if entry["state"] != "unknown" {
		t.Errorf("url state = %v, want unknown", entry)
	}
	if _, isNumber := target["firing"].(float64); !isNumber {
		t.Errorf("firing = %v, want a number", target["firing"])
	}
	if _, isNumber := target["suppressed"].(float64); !isNumber {
		t.Errorf("suppressed = %v, want a number", target["suppressed"])
	}
}

func TestTargetsStatesAfterPolls(t *testing.T) {
	dead := httptest.NewServer(http.HandlerFunc(http.NotFound))
	dead.Close()
	deadTarget := config.Target{
		Name:         "alpha-dead",
		URLs:         []string{dead.URL},
		Timeout:      config.Duration{Duration: 500 * time.Millisecond},
		PollInterval: config.Duration{Duration: 20 * time.Millisecond},
	}
	// Targets sort by name: alpha-dead (down) first, billing (active) second.
	hs := newHarnessWithTargets(t, nil, deadTarget)
	hs.start(t)
	hs.waitState(t, "billing", targetStateActive)
	hs.waitState(t, "alpha-dead", targetStateDown)

	code, _, body := getJSON(t, hs.h, http.MethodGet, "/api/v1/targets", "")
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	data, _ := body["data"].([]any)
	if len(data) != 2 {
		t.Fatalf("data = %v, want two targets", body["data"])
	}
	first := data[0].(map[string]any)
	second := data[1].(map[string]any)
	if first["name"] != "alpha-dead" || first["state"] != targetStateDown {
		t.Errorf("first target = %v/%v, want alpha-dead down", first["name"], first["state"])
	}
	if second["name"] != "billing" || second["state"] != targetStateActive {
		t.Errorf("second target = %v/%v, want billing active", second["name"], second["state"])
	}
	if first["lastPoll"] == "" || second["lastPoll"] == "" {
		t.Errorf("lastPoll missing after polls: %v %v", first["lastPoll"], second["lastPoll"])
	}
	// The dead target carries the sanitized per-URL error.
	urls, _ := first["urls"].([]any)
	entry := urls[0].(map[string]any)
	if entry["state"] != "down" || entry["error"] == "" {
		t.Errorf("dead url entry = %v, want state down with an error text", entry)
	}
}

func TestTargetAlertsShape(t *testing.T) {
	hs := newHarnessWithTargets(t, map[string]string{"team": "ops"})
	hs.am.setAlerts(mkAlert("fp-a"))
	hs.start(t)
	waitBillingAlerts(t, hs.poller, func(alerts []alertmanager.Alert) bool { return len(alerts) == 1 })

	code, _, body := getJSON(t, hs.h, http.MethodGet, "/api/v1/targets/billing/alerts", "")
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	if body["status"] != "success" {
		t.Errorf("status = %v, want success", body["status"])
	}
	data, _ := body["data"].([]any)
	if len(data) != 1 {
		t.Fatalf("data = %v, want one alert", body["data"])
	}
	alert := data[0].(map[string]any)

	// labels: final labels; sourceLabels: the pristine ones; both objects.
	labels := alert["labels"].(map[string]any)
	if labels["team"] != "ops" || labels["alertname"] != "HighErrorRate" {
		t.Errorf("labels = %v, want the final label set", labels)
	}
	source := alert["sourceLabels"].(map[string]any)
	if _, overridden := source["team"]; overridden {
		t.Errorf("sourceLabels = %v, want the pristine labels without the configured team", source)
	}
	if alert["sourceFingerprint"] != "fp-a" {
		t.Errorf("sourceFingerprint = %v, want fp-a", alert["sourceFingerprint"])
	}
	if alert["fingerprint"] == "fp-a" {
		t.Errorf("fingerprint = %v, want the relayed fingerprint after decoration", alert["fingerprint"])
	}
	annotations := alert["annotations"].(map[string]any)
	if annotations["summary"] != "summary fp-a" {
		t.Errorf("annotations = %v, want the alert annotations", annotations)
	}
	if _, present := alert["endsAt"]; present {
		t.Errorf("endsAt present on a zero-time alert: %v", alert)
	}
	if alert["startsAt"] == "" {
		t.Errorf("startsAt missing: %v", alert)
	}
	status := alert["status"].(map[string]any)
	if status["state"] != "active" {
		t.Errorf("status.state = %v, want active", status)
	}
	for _, key := range []string{"silencedBy", "inhibitedBy"} {
		if arr, ok := status[key].([]any); !ok {
			t.Errorf("status.%s = %v, want an array", key, status[key])
		} else if len(arr) != 0 {
			t.Errorf("status.%s = %v, want empty", key, arr)
		}
	}
}

func TestTargetAlertsAfterSilencing(t *testing.T) {
	hs := newHarnessWithTargets(t, nil)
	hs.am.setAlerts(mkAlert("fp-a", "sil-1"), mkAlert("fp-b"))
	hs.start(t)
	waitBillingAlerts(t, hs.poller, func(alerts []alertmanager.Alert) bool { return len(alerts) == 2 })

	code, _, body := getJSON(t, hs.h, http.MethodGet, "/api/v1/targets/billing/alerts", "")
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	data, _ := body["data"].([]any)
	if len(data) != 2 {
		t.Fatalf("data = %v, want two alerts", body["data"])
	}
	// The snapshot is sorted by fingerprint: fp-a first.
	first := data[0].(map[string]any)
	if first["fingerprint"] != "fp-a" {
		t.Errorf("first alert = %v, want fp-a (sorted)", first["fingerprint"])
	}
	silencedBy := first["status"].(map[string]any)["silencedBy"].([]any)
	if len(silencedBy) != 1 || silencedBy[0] != "sil-1" {
		t.Errorf("silencedBy = %v, want [sil-1]", silencedBy)
	}
}

func TestTargetAlertsUnknownTargetAndMethod(t *testing.T) {
	hs := newHarnessWithTargets(t, nil)
	code, _, body := getJSON(t, hs.h, http.MethodGet, "/api/v1/targets/unknown/alerts", "")
	if code != http.StatusNotFound || body["errorType"] != errTypeNotFound {
		t.Errorf("unknown target = (%d, %v), want 404 %q", code, body["errorType"], errTypeNotFound)
	}
	code, header, body := getJSON(t, hs.h, http.MethodDelete, "/api/v1/targets/billing/alerts", "")
	if code != http.StatusMethodNotAllowed || header.Get("Allow") != http.MethodGet {
		t.Errorf("wrong method = (%d, %q), want 405 with Allow GET", code, header.Get("Allow"))
	}
	if body["errorType"] != errTypeMethodNotAllowed {
		t.Errorf("errorType = %v, want %q", body["errorType"], errTypeMethodNotAllowed)
	}
}

// TestSilenceHandlerNewRejectsBadOptions pins the option validation of the
// silence API constructor: a negative body read timeout is rejected by
// name, and the poller stays required.
func TestSilenceHandlerNewRejectsBadOptions(t *testing.T) {
	if _, err := New(Options{BodyReadTimeout: -time.Second}); err == nil || !strings.Contains(err.Error(), "must not be negative") {
		t.Errorf("negative body read timeout error = %v, want a rejection naming it", err)
	}
	if _, err := New(Options{}); err == nil || !strings.Contains(err.Error(), "poller is required") {
		t.Errorf("nil poller error = %v, want the poller requirement", err)
	}
}
