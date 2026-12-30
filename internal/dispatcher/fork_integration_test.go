// Integration tests for the fork delivery against an httptest Keep
// emulator through the real keep client: one JSON array request per batch
// on the generic endpoint, the provider_id query parameter, the status
// lifecycle and the order preservation under a retry.
package dispatcher

import (
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/config"
	"github.com/BigKAA/amrelay/internal/state"
)

// forkEventFor builds one fork event with a distinct alertname and, for the
// suppressed status, the silencedBy list the tracker carries.
func forkEventFor(status, alertname string) state.Event {
	e := event(status, "fp-"+strings.ToLower(alertname))
	e.Alert.Labels["alertname"] = alertname
	e.Alert.Labels["instance"] = "web-1"
	if status == state.StatusSuppressed {
		e.Alert.Status.SilencedBy = []string{"silence-" + strings.ToLower(alertname)}
	}
	return e
}

// forkIntegrationConfig returns a fork-mode configuration pointing at the
// emulator.
func forkIntegrationConfig(t *testing.T, addr string) *config.Config {
	t.Helper()
	cfg := forkRouteConfig(state.ModeFork)
	cfg.Keep.URL = "http://" + addr
	return cfg
}

// decodedDTOArray decodes the DTO array of a recorded request.
func decodedDTOArray(t *testing.T, body string) []map[string]any {
	t.Helper()
	var decoded []map[string]any
	if err := json.Unmarshal([]byte(body), &decoded); err != nil {
		t.Fatalf("decode DTO array %s: %v", body, err)
	}
	return decoded
}

// TestIntegrationForkDelivery checks the full request shape of the fork
// delivery: one POST per batch on /alerts/event with the provider_id query
// parameter and the DTO array body in event order.
func TestIntegrationForkDelivery(t *testing.T) {
	t.Parallel()
	rec, srv := newKeepRecorder(t, http.StatusAccepted)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	serveOn(t, srv, ln)

	cfg := forkIntegrationConfig(t, ln.Addr().String())
	d, _ := newDispatcher(t, Options{Config: cfg, UserAgent: "amrelay/test"})
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	if !d.Enqueue("billing", []state.Event{
		forkEventFor(state.StatusFiring, "HighCPU"),
		forkEventFor(state.StatusSuppressed, "MaintenanceWindow"),
		forkEventFor(state.StatusResolved, "DiskFull"),
	}) {
		t.Fatal("enqueue failed")
	}
	waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 3 && s.QueueDepth == 0 })

	if rec.count() != 1 {
		t.Fatalf("requests = %d, want one request for the whole batch", rec.count())
	}
	first := rec.request(0)
	if first.method != http.MethodPost {
		t.Errorf("method = %s, want POST", first.method)
	}
	if first.path != "/alerts/event" {
		t.Errorf("path = %s, want /alerts/event", first.path)
	}
	if got := first.query.Get("provider_id"); got != "prov-fork" {
		t.Errorf("provider_id = %q, want prov-fork", got)
	}
	if first.apiKey != "keep-key" {
		t.Errorf("X-API-KEY = %q, want the configured key", first.apiKey)
	}
	if first.userAgent != "amrelay/test" {
		t.Errorf("User-Agent = %q, want amrelay/test", first.userAgent)
	}

	dtos := decodedDTOArray(t, first.body)
	if len(dtos) != 3 {
		t.Fatalf("DTOs = %d, want 3", len(dtos))
	}
	wantIDs := []string{"HighCPU", "MaintenanceWindow", "DiskFull"}
	wantStatuses := []string{state.StatusFiring, state.StatusSuppressed, state.StatusResolved}
	for i, dto := range dtos {
		if dto["id"] != wantIDs[i] {
			t.Errorf("DTOs[%d].id = %v, want %s (order follows the event order)", i, dto["id"], wantIDs[i])
		}
		if dto["status"] != wantStatuses[i] {
			t.Errorf("DTOs[%d].status = %v, want %s", i, dto["status"], wantStatuses[i])
		}
		if _, present := dto["sourceLabels"]; !present {
			t.Errorf("DTOs[%d] misses sourceLabels", i)
		}
		if _, present := dto["sourceFingerprint"]; !present {
			t.Errorf("DTOs[%d] misses sourceFingerprint", i)
		}
	}
	payload, ok := dtos[1]["payload"].(map[string]any)
	if !ok {
		t.Fatalf("DTOs[1].payload = %v, want an object", dtos[1]["payload"])
	}
	silencedBy, ok := payload["silencedBy"].([]any)
	if !ok || len(silencedBy) != 1 || silencedBy[0] != "silence-maintenancewindow" {
		t.Errorf("DTOs[1].payload.silencedBy = %v, want the silence id", payload["silencedBy"])
	}
	if _, present := dtos[0]["payload"].(map[string]any)["silencedBy"]; present {
		t.Error("DTOs[0] is firing and must not carry silencedBy")
	}
}

// TestIntegrationForkStatusLifecycle drives firing -> suppressed -> firing
// -> resolved through the dispatcher and expects four requests in order
// with the matching DTO statuses, the suppressed one carrying silencedBy.
func TestIntegrationForkStatusLifecycle(t *testing.T) {
	t.Parallel()
	rec, srv := newKeepRecorder(t, http.StatusAccepted)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	serveOn(t, srv, ln)

	cfg := forkIntegrationConfig(t, ln.Addr().String())
	d, _ := newDispatcher(t, Options{Config: cfg})
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	lifecycle := []string{state.StatusFiring, state.StatusSuppressed, state.StatusFiring, state.StatusResolved}
	for _, status := range lifecycle {
		if !d.Enqueue("billing", []state.Event{forkEventFor(status, "FlappingAlert")}) {
			t.Fatalf("enqueue %s failed", status)
		}
	}
	waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 4 && s.QueueDepth == 0 })

	if rec.count() != 4 {
		t.Fatalf("requests = %d, want one per status change (4)", rec.count())
	}
	for i, status := range lifecycle {
		dtos := decodedDTOArray(t, rec.request(i).body)
		if len(dtos) != 1 {
			t.Fatalf("request %d carries %d DTOs, want 1", i+1, len(dtos))
		}
		if dtos[0]["status"] != status {
			t.Errorf("request %d status = %v, want %s", i+1, dtos[0]["status"], status)
		}
		payload, ok := dtos[0]["payload"].(map[string]any)
		if !ok {
			t.Fatalf("request %d payload = %v, want an object", i+1, dtos[0]["payload"])
		}
		_, silenced := payload["silencedBy"]
		if status == state.StatusSuppressed && !silenced {
			t.Errorf("request %d payload misses silencedBy for the suppressed status: %v", i+1, payload)
		}
		if status != state.StatusSuppressed && silenced {
			t.Errorf("request %d payload carries silencedBy for status %s: %v", i+1, status, payload)
		}
	}
}

// TestIntegrationForkRetryOrderPreserved checks that a 503 repeats the same
// DTO array body and delivers it exactly once, with the following batch in
// order.
func TestIntegrationForkRetryOrderPreserved(t *testing.T) {
	t.Parallel()
	rec, srv := newKeepRecorder(t, http.StatusAccepted)
	rec.mu.Lock()
	rec.failFirst = 1
	rec.failStatus = http.StatusServiceUnavailable
	rec.mu.Unlock()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	serveOn(t, srv, ln)

	cfg := forkIntegrationConfig(t, ln.Addr().String())
	d, _ := newDispatcher(t, Options{
		Config:  cfg,
		Backoff: func(int) time.Duration { return 2 * time.Millisecond },
	})
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	if !d.Enqueue("billing", []state.Event{forkEventFor(state.StatusFiring, "FirstAlert")}) {
		t.Fatal("enqueue batch 1 failed")
	}
	if !d.Enqueue("billing", []state.Event{forkEventFor(state.StatusResolved, "SecondAlert")}) {
		t.Fatal("enqueue batch 2 failed")
	}
	waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 2 && s.Retries == 1 })

	if rec.count() != 3 {
		t.Fatalf("requests = %d, want the 503 then the two deliveries in order", rec.count())
	}
	if rec.request(0).body != rec.request(1).body {
		t.Errorf("the retried payload changed:\n%s\n%s", rec.request(0).body, rec.request(1).body)
	}
	first := decodedDTOArray(t, rec.request(1).body)
	second := decodedDTOArray(t, rec.request(2).body)
	if len(first) != 1 || first[0]["id"] != "FirstAlert" {
		t.Errorf("first delivery = %v, want FirstAlert", first)
	}
	if len(second) != 1 || second[0]["id"] != "SecondAlert" {
		t.Errorf("second delivery = %v, want SecondAlert in order", second)
	}
}
