//go:build integration

// Integration test against a real Alertmanager. It is skipped unless the
// AMRELAY_TEST_ALERTMANAGER_URL environment variable holds the base URL of
// an Alertmanager instance (for example http://alertmanager:9093). Run it
// next to the container:
//
//	go test -race -count=1 -tags integration ./internal/alertmanager/
//
// The scenario posts two short-lived alerts, silences exactly one of them,
// checks the union and filter behavior of Client.Alerts, and cleans the
// silence up afterwards in every case.
package alertmanager

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"testing"
	"time"
)

// TestIntegrationAlertsFilterAndSilence runs the full poll -> silence ->
// filter -> unsilence scenario against a real Alertmanager.
func TestIntegrationAlertsFilterAndSilence(t *testing.T) {
	base := os.Getenv("AMRELAY_TEST_ALERTMANAGER_URL")
	if base == "" {
		t.Skip("AMRELAY_TEST_ALERTMANAGER_URL is not set")
	}

	ctx := context.Background()
	httpClient := &http.Client{Timeout: 10 * time.Second}

	// The Makefile target and a CI service container can start the test
	// before Alertmanager listens; wait until it reports ready so the
	// first POST does not hit a closed port.
	waitReady(t, httpClient, base)

	now := time.Now().UTC()
	endsAt := now.Add(2 * time.Minute) // alerts vanish on their own if cleanup fails

	nameOne := fmt.Sprintf("amrelay-it-one-%d", now.UnixNano())
	nameTwo := fmt.Sprintf("amrelay-it-two-%d", now.UnixNano())
	labelsOne := map[string]string{"alertname": nameOne, "team": "amrelay-it"}
	labelsTwo := map[string]string{"alertname": nameTwo, "team": "amrelay-it"}

	// Post the two alerts.
	postAlerts(t, httpClient, base, []map[string]any{
		{
			"labels":       labelsOne,
			"annotations":  map[string]string{"summary": "integration alert one"},
			"startsAt":     now.Format(time.RFC3339Nano),
			"endsAt":       endsAt.Format(time.RFC3339Nano),
			"generatorURL": "https://prometheus.example/graph?alert=one",
		},
		{
			"labels":       labelsTwo,
			"annotations":  map[string]string{"summary": "integration alert two"},
			"startsAt":     now.Format(time.RFC3339Nano),
			"endsAt":       endsAt.Format(time.RFC3339Nano),
			"generatorURL": "https://prometheus.example/graph?alert=two",
		},
	})

	// Silence exactly one of them.
	silenceID := postSilence(t, httpClient, base, map[string]any{
		"matchers":  []map[string]any{{"name": "alertname", "value": nameOne, "isRegex": false}},
		"startsAt":  now.Format(time.RFC3339Nano),
		"endsAt":    now.Add(5 * time.Minute).Format(time.RFC3339Nano),
		"createdBy": "amrelay-integration-test",
		"comment":   "temporary silence for the amrelay integration test",
	})
	t.Cleanup(func() {
		if silenceID == "" {
			return
		}
		deleteSilence(t, httpClient, base, silenceID)
		// Wait until the silencedBy list of the alert is empty again, so a
		// rerun never sees a stale silence. An absent alert counts as
		// unsilenced too: the alerts expire after two minutes, so a healthy
		// run whose cleanup takes long must not fail here.
		waitFor(t, 30*time.Second, "silence removal", func() bool {
			return silencedByOf(fetchRawAlerts(t, httpClient, base), nameOne) <= 0
		})
	})

	// Wait until the real Alertmanager reports the silence on the alert.
	waitFor(t, 10*time.Second, "silence to appear on the alert", func() bool {
		return silencedByOf(fetchRawAlerts(t, httpClient, base), nameOne) > 0
	})

	// The client sees both alerts; the silenced one carries its silence.
	client := mustClient(t, Options{URLs: []string{base}, Timeout: 10 * time.Second})
	res, err := client.Alerts(ctx)
	if err != nil {
		t.Fatalf("Alerts: %v", err)
	}
	var gotOne, gotTwo bool
	for _, a := range res.Alerts {
		switch a.Labels["alertname"] {
		case nameOne:
			gotOne = true
			if len(a.Status.SilencedBy) == 0 {
				t.Errorf("alert %s is silenced but SilencedBy is empty", nameOne)
			}
		case nameTwo:
			gotTwo = true
			if len(a.Status.SilencedBy) != 0 {
				t.Errorf("alert %s is not silenced but SilencedBy = %v", nameTwo, a.Status.SilencedBy)
			}
		}
	}
	if !gotOne || !gotTwo {
		t.Fatalf("Alerts returned %d alerts; gotOne=%v gotTwo=%v", len(res.Alerts), gotOne, gotTwo)
	}
	for _, e := range res.Endpoints {
		if e.Err != nil {
			t.Errorf("endpoint %s: %v", e.URL, e.Err)
		}
	}

	// The filter passes a matchers string and limits the response.
	filtered := mustClient(t, Options{
		URLs:    []string{base},
		Timeout: 10 * time.Second,
		Filter:  fmt.Sprintf("alertname=%q", nameOne),
	})
	resFiltered, err := filtered.Alerts(ctx)
	if err != nil {
		t.Fatalf("filtered Alerts: %v", err)
	}
	if len(resFiltered.Alerts) != 1 || resFiltered.Alerts[0].Labels["alertname"] != nameOne {
		names := make([]string, 0, len(resFiltered.Alerts))
		for _, a := range resFiltered.Alerts {
			names = append(names, a.Labels["alertname"])
		}
		t.Fatalf("filtered Alerts = %v, want exactly %s", names, nameOne)
	}
}

// rawAlert is the subset of the API v2 alert the raw checks need.
type rawAlert struct {
	Labels map[string]string `json:"labels"`
	Status struct {
		SilencedBy []string `json:"silencedBy"`
	} `json:"status"`
}

// silencedByOf returns how many silences cover the alert with this name,
// or -1 when the alert is absent (expired).
func silencedByOf(alerts []rawAlert, name string) int {
	for _, a := range alerts {
		if a.Labels["alertname"] == name {
			return len(a.Status.SilencedBy)
		}
	}
	return -1
}

// fetchRawAlerts GETs /api/v2/alerts with the plain http client.
func fetchRawAlerts(t *testing.T, client *http.Client, base string) []rawAlert {
	t.Helper()
	resp, err := client.Get(base + "/api/v2/alerts")
	if err != nil {
		t.Fatalf("GET /api/v2/alerts: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v2/alerts: status %d", resp.StatusCode)
	}
	var alerts []rawAlert
	if err := json.NewDecoder(resp.Body).Decode(&alerts); err != nil {
		t.Fatalf("decode alerts: %v", err)
	}
	return alerts
}

// postAlerts POSTs the alert list; Alertmanager answers 200 with an empty body.
func postAlerts(t *testing.T, client *http.Client, base string, alerts []map[string]any) {
	t.Helper()
	body, err := json.Marshal(alerts)
	if err != nil {
		t.Fatalf("marshal alerts: %v", err)
	}
	resp, err := client.Post(base+"/api/v2/alerts", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST /api/v2/alerts: %v", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/v2/alerts: status %d", resp.StatusCode)
	}
}

// postSilence creates a silence and returns its ID.
func postSilence(t *testing.T, client *http.Client, base string, silence map[string]any) string {
	t.Helper()
	body, err := json.Marshal(silence)
	if err != nil {
		t.Fatalf("marshal silence: %v", err)
	}
	resp, err := client.Post(base+"/api/v2/silences", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST /api/v2/silences: %v", err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/v2/silences: status %d, body %s", resp.StatusCode, string(data))
	}
	var created struct {
		SilenceID string `json:"silenceID"`
	}
	if err := json.Unmarshal(data, &created); err != nil {
		t.Fatalf("decode silenceID: %v", err)
	}
	if created.SilenceID == "" {
		t.Fatal("Alertmanager returned an empty silenceID")
	}
	return created.SilenceID
}

// deleteSilence removes a silence; an already gone silence is fine.
func deleteSilence(t *testing.T, client *http.Client, base, id string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodDelete, base+"/api/v2/silence/"+id, nil)
	if err != nil {
		t.Fatalf("build delete request: %v", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("DELETE /api/v2/silence/%s: %v", id, err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNotFound {
		t.Fatalf("DELETE /api/v2/silence/%s: status %d", id, resp.StatusCode)
	}
}

// waitReady polls GET /-/ready until Alertmanager reports 200 or the bounded
// timeout passes; the timeout failure names the base URL and the last error.
func waitReady(t *testing.T, client *http.Client, base string) {
	t.Helper()
	const (
		timeout = 15 * time.Second
		pause   = 250 * time.Millisecond
	)
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		resp, err := client.Get(base + "/-/ready")
		if err != nil {
			lastErr = err
		} else {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
			lastErr = fmt.Errorf("status %d", resp.StatusCode)
		}
		time.Sleep(pause)
	}
	t.Fatalf("Alertmanager at %s is not ready after %s: %v", base, timeout, lastErr)
}

// waitFor polls until cond holds or the timeout passes.
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}
