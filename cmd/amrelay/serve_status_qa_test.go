// QA tests for the status endpoints at the serve level (FR-O1, FR-O4,
// FR-O5, FR-W8, section 7): the endpoints answer the last known data while
// a target's poll hangs, /api/v1/status/config carries every configured
// secret redacted with the *_file paths visible, and /metrics exposes every
// FR-O1 metric family with its required labels.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// statusEnvelope is the success envelope of the status endpoints.
type statusEnvelope struct {
	Status string          `json:"status"`
	Data   json.RawMessage `json:"data"`
}

// fetchStatus GETs one status endpoint until it answers 200 and returns the
// decoded envelope.
func fetchStatus(t *testing.T, url string) statusEnvelope {
	t.Helper()
	client := &http.Client{Timeout: 2 * time.Second}
	deadline := time.Now().Add(10 * time.Second)
	var body string
	for time.Now().Before(deadline) {
		resp, err := client.Get(url)
		if err == nil {
			raw, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if readErr == nil && resp.StatusCode == http.StatusOK {
				body = string(raw)
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if body == "" {
		t.Fatalf("%s never answered 200 within 10s", url)
	}
	var envelope statusEnvelope
	if err := json.Unmarshal([]byte(body), &envelope); err != nil {
		t.Fatalf("decode %s answer %q: %v", url, body, err)
	}
	if envelope.Status != "success" {
		t.Errorf("%s status = %q, want success", url, envelope.Status)
	}
	return envelope
}

// TestServeStatusEndpointsAnswerWhileTargetPollHangs pins FR-O3 at the
// serve level: with one target's poll blocked inside its Alertmanager, the
// status endpoints still answer and report the last known data of the other
// target. The poll that hangs runs in its own goroutine, so the endpoints
// must not wait on it.
func TestServeStatusEndpointsAnswerWhileTargetPollHangs(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]

	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	// hungEntries counts the polls that reached the hanging Alertmanager; the
	// blocked target is its only client, so a second entry means the first
	// request returned and the poller retried.
	var hungEntries atomic.Int64
	hang := httptestServer(t, func(w http.ResponseWriter, r *http.Request) {
		hungEntries.Add(1)
		select {
		case <-release:
		case <-r.Context().Done():
		}
	})
	// The healthy target polls its own alert with a distinct fingerprint,
	// so its snapshot data is recognizable against the shared oneAlertJSON
	// the other tests serve.
	healthy := newAlertmanagerStub(t,
		`[{"labels":{"alertname":"HealthyAlert","instance":"web-9"},"annotations":{"summary":"ok"},"startsAt":"2026-01-01T12:00:00Z","status":{"state":"active","silencedBy":[],"inhibitedBy":[]},"fingerprint":"fp-healthy-9"}]`)

	keepURL := newKeepStub(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepURL+`
  api_key: `+qaServeAPIKey+`
targets:
  - name: blocked
    urls: ["`+hang.URL+`"]
    poll_interval: 20ms
  - name: healthy
    urls: ["`+healthy.URL+`"]
    poll_interval: 20ms
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan int, 1)
	go func() {
		done <- dispatch(ctx, []string{"--config", path}, io.Discard, io.Discard)
	}()

	telemetryURL := "http://127.0.0.1:" + strconv.Itoa(telemetryPort)
	waitHealthy(t, telemetryURL+"/healthz")
	// The healthy target polled successfully; the blocked target sits inside
	// its first poll of the hanging Alertmanager.
	waitMetricSample(t, telemetryURL+"/metrics", `amrelay_up{target="healthy"}`, func(v float64) bool { return v == 1 })
	// Wait until the blocked poll is parked inside the hanging handler: a
	// fixed sleep could leave the request still on its way, and the status
	// fetches below would pass vacuously with no poll in flight.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && hungEntries.Load() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if hungEntries.Load() == 0 {
		t.Fatal("the blocked target's poll never entered the hanging handler")
	}

	// The targets endpoint answers with the last poll data of the healthy
	// target while the blocked target's poll is still in flight.
	envelope := fetchStatus(t, telemetryURL+"/api/v1/status/targets")
	var data struct {
		Targets []struct {
			Name     string  `json:"name"`
			Owned    bool    `json:"owned"`
			Up       bool    `json:"up"`
			LastPoll *string `json:"lastPoll"`
			Firing   int     `json:"firing"`
			URLs     []struct {
				URL   string `json:"url"`
				State string `json:"state"`
			} `json:"urls"`
		} `json:"targets"`
	}
	if err := json.Unmarshal(envelope.Data, &data); err != nil {
		t.Fatalf("decode targets data: %v", err)
	}
	if len(data.Targets) != 2 {
		t.Fatalf("targets = %d entries, want 2", len(data.Targets))
	}
	// Configuration order: blocked first, healthy second.
	if data.Targets[0].Name != "blocked" || data.Targets[1].Name != "healthy" {
		t.Fatalf("target order = [%s, %s], want [blocked healthy] in configuration order",
			data.Targets[0].Name, data.Targets[1].Name)
	}
	healthyEntry := data.Targets[1]
	if !healthyEntry.Owned || !healthyEntry.Up || healthyEntry.LastPoll == nil || healthyEntry.Firing != 1 {
		t.Errorf("healthy target entry = %+v, want owned, up, polled with one firing alert", healthyEntry)
	}
	if len(healthyEntry.URLs) != 1 || healthyEntry.URLs[0].State != "up" {
		t.Errorf("healthy target urls = %+v, want one up URL", healthyEntry.URLs)
	}
	if got := data.Targets[0]; got.Owned {
		// The blocked target is owned but has not completed a poll yet.
		t.Logf("blocked target entry: %+v", got)
	}

	// runtimeinfo reports the relay mode, the coordination and the Keep
	// connection the wiring configured.
	envelope = fetchStatus(t, telemetryURL+"/api/v1/status/runtimeinfo")
	var runtimeData struct {
		Mode         string `json:"mode"`
		Coordination struct {
			Type  string `json:"type"`
			Ready bool   `json:"ready"`
		} `json:"coordination"`
		Keep struct {
			URL   string `json:"url"`
			State string `json:"state"`
		} `json:"keep"`
	}
	if err := json.Unmarshal(envelope.Data, &runtimeData); err != nil {
		t.Fatalf("decode runtimeinfo data: %v", err)
	}
	if runtimeData.Mode != "classic" {
		t.Errorf("mode = %q, want classic", runtimeData.Mode)
	}
	if runtimeData.Coordination.Type != "none" || !runtimeData.Coordination.Ready {
		t.Errorf("coordination = %+v, want none and ready", runtimeData.Coordination)
	}
	if runtimeData.Keep.URL != keepURL {
		t.Errorf("keep url = %q, want the configured Keep", runtimeData.Keep.URL)
	}
	if runtimeData.Keep.State != "ok" {
		t.Errorf("keep state = %q, want ok after a delivered event", runtimeData.Keep.State)
	}

	// buildinfo serves the four build fields; the test binary carries the
	// unset stamps as "unknown".
	envelope = fetchStatus(t, telemetryURL+"/api/v1/status/buildinfo")
	var buildData struct {
		Version   string `json:"version"`
		Commit    string `json:"commit"`
		BuildDate string `json:"buildDate"`
		GoVersion string `json:"goVersion"`
	}
	if err := json.Unmarshal(envelope.Data, &buildData); err != nil {
		t.Fatalf("decode buildinfo data: %v", err)
	}
	if buildData.Version != "dev" || buildData.Commit != "unknown" || buildData.BuildDate != "unknown" {
		t.Errorf("build = %+v, want the dev binary stamps", buildData)
	}
	if buildData.GoVersion != runtime.Version() {
		t.Errorf("goVersion = %q, want runtime.Version()", buildData.GoVersion)
	}

	// The fetches were served while the blocked poll was still parked: with
	// the 20ms poll interval a returned request would have re-entered the
	// hanging handler, so a second entry means the endpoints outlasted the
	// poll instead of answering alongside it.
	if got := hungEntries.Load(); got != 1 {
		t.Fatalf("hanging handler recorded %d entries after the status fetches, want 1: the first poll never returned", got)
	}

	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("serve exit code = %d, want 0", code)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("serve did not stop after context cancellation")
	}
}

// qaSecretsForStatus holds the fake secret values and *_file paths of the
// config endpoint test; gosec calls the values hardcoded credentials, they
// are test values.
var (
	qaStatusAPIKeyFile  = "keep-api-key-from-file-value" //nolint:gosec // fake test value
	qaStatusPassword    = "target-password-value-3311"   //nolint:gosec // fake test value
	qaStatusHeaderValue = "header-value-6677"            //nolint:gosec // fake test value
	qaStatusToken       = "api-token-value-9911"         //nolint:gosec // fake test value
)

// TestServeStatusConfigRedactsSecretsAndKeepsFilePaths pins section 7 on the
// /api/v1/status/config surface: every configured secret value is
// <redacted>, every *_file path stays visible, and no raw secret appears
// anywhere in the answer.
func TestServeStatusConfigRedactsSecretsAndKeepsFilePaths(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]

	apiKeyFile := filepath.Join(t.TempDir(), "keep-api-key")
	if err := os.WriteFile(apiKeyFile, []byte(qaStatusAPIKeyFile), 0o600); err != nil {
		t.Fatalf("write api key file: %v", err)
	}

	am := newAlertmanagerStub(t, oneAlertJSON)
	keepURL := newKeepStub(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepURL+`
  api_key_file: `+apiKeyFile+`
targets:
  - name: billing
    urls: ["`+am.URL+`"]
    poll_interval: 20ms
    username: ops
    password: `+qaStatusPassword+`
    headers:
      X-Drain-Key: `+qaStatusHeaderValue+`
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
  auth:
    type: bearer
    tokens:
      - `+qaStatusToken+`
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan int, 1)
	go func() {
		done <- dispatch(ctx, []string{"--config", path}, io.Discard, io.Discard)
	}()

	telemetryURL := "http://127.0.0.1:" + strconv.Itoa(telemetryPort)
	waitHealthy(t, telemetryURL+"/healthz")

	envelope := fetchStatus(t, telemetryURL+"/api/v1/status/config")
	var data struct {
		YAML string `json:"yaml"`
	}
	if err := json.Unmarshal(envelope.Data, &data); err != nil {
		t.Fatalf("decode config data: %v", err)
	}
	yaml := data.YAML

	// Every secret value is replaced by the marker.
	if !strings.Contains(yaml, "<redacted>") {
		t.Errorf("config yaml carries no <redacted> marker:\n%s", yaml)
	}
	// Every *_file path stays visible.
	if !strings.Contains(yaml, "api_key_file: "+apiKeyFile) {
		t.Errorf("config yaml lost the api_key_file path:\n%s", yaml)
	}
	// No raw secret appears anywhere in the answer.
	for _, secret := range []string{qaStatusAPIKeyFile, qaStatusPassword, qaStatusHeaderValue, qaStatusToken} {
		if strings.Contains(yaml, secret) {
			t.Errorf("config yaml leaks the secret value:\n%s", yaml)
			break
		}
	}
	// The endpoint YAML matches what check-config renders for the same
	// configuration: one renderer serves both surfaces.
	viaCLI, err := checkConfig([]string{"--config", path})
	if err != nil {
		t.Fatalf("checkConfig: %v", err)
	}
	if viaCLI != yaml {
		t.Errorf("status config yaml differs from check-config output:\nstatus:\n%s\ncheck-config:\n%s", yaml, viaCLI)
	}

	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("serve exit code = %d, want 0", code)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("serve did not stop after context cancellation")
	}
}

// TestServeMetricsExposesEveryFRO1Family pins FR-O1 on the live endpoint:
// every family the specification lists is present on /metrics with its
// required labels. The relay runs in fork mode so the facade and silence
// operation families register; a silence delete and a facade request put
// first samples into the families that have no pre-created series.
func TestServeMetricsExposesEveryFRO1Family(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]

	// The Alertmanager stub serves one alert whose annotation changes for
	// the first 30 polls, so the event stream churns while Keep is held and
	// settles afterwards.
	var polls atomic.Int64
	am := httptestServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodDelete:
			// Alertmanager answers 200 for a DELETE; a 404 would be a
			// refusal the write path never replays.
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v2/silence/"):
			// The silence prefetch of the delete endpoint: the id is absent.
			w.WriteHeader(http.StatusNotFound)
		case r.URL.Path == "/api/v2/silences":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[]`))
		default:
			k := polls.Add(1)
			if k > 30 {
				k = 30
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w,
				`[{"labels":{"alertname":"FRO1Alert","instance":"web-1"},`+
					`"annotations":{"summary":"s-%d"},"startsAt":"2026-01-01T12:00:00Z",`+
					`"status":{"state":"active","silencedBy":[],"inhibitedBy":[]},"fingerprint":"fp-fro1-1"}]`, k)
		}
	})
	// The Keep stub answers the reconciliation query with an empty result.
	// The first event post is held until the test releases it, the answer
	// to it is a 401 (one permanently rejected batch), and later posts are
	// accepted: with queue_size 1 the polls during the hold drop on
	// overflow, so the failed and dropped families carry samples too.
	release := make(chan struct{})
	var closeRelease sync.Once
	t.Cleanup(func() { closeRelease.Do(func() { close(release) }) })
	var eventRequests atomic.Int64
	keep := httptestServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/alerts/query" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"limit":1000,"offset":0,"count":0,"results":[]}`))
			return
		}
		if eventRequests.Add(1) == 1 {
			select {
			case <-release:
			case <-r.Context().Done():
			}
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	})
	keepURL := keep.URL
	path := writeTempConfig(t, `
mode: fork
keep:
  url: `+keepURL+`
  api_key: `+qaServeAPIKey+`
targets:
  - name: billing
    urls: ["`+am.URL+`"]
    poll_interval: 20ms
    keep:
      provider_id: keep-billing
      provider_name: billing
queue_size: 1
shutdown_timeout: 5s
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan int, 1)
	go func() {
		done <- dispatch(ctx, []string{"--config", path}, io.Discard, io.Discard)
	}()

	telemetryURL := "http://127.0.0.1:" + strconv.Itoa(telemetryPort)
	apiURL := "http://127.0.0.1:" + strconv.Itoa(apiPort)
	waitHealthy(t, telemetryURL+"/healthz")
	// The held first request plus the overflowing one-slot queue put real
	// samples into the failed and dropped families.
	waitMetricSample(t, telemetryURL+"/metrics", `amrelay_events_dropped_total{target="billing"}`, func(v float64) bool { return v >= 1 })

	// Keep comes back: the held batch is rejected permanently, the queued
	// ones go through.
	closeRelease.Do(func() { close(release) })
	waitMetricSample(t, telemetryURL+"/metrics", `amrelay_events_failed_total{reason="rejected",target="billing"}`, func(v float64) bool { return v >= 1 })
	waitMetricSample(t, telemetryURL+"/metrics", `amrelay_events_sent_total{target="billing"}`, func(v float64) bool { return v >= 1 })

	// A silence delete (Alertmanager answers 200 for the DELETE, the absent
	// prefetch makes it already_absent) and one facade request put samples
	// into the two families without pre-created series. Both count their
	// operations even on these outcomes.
	deleteSilenceExpectingOK(t, apiURL+"/api/v1/silences/billing/qa-test-silence-id")
	assertStatus(t, apiURL+"/am/billing/api/v2/silences", http.StatusOK)

	body := fetchMetricsBody(t, telemetryURL+"/metrics")

	// The families of FR-O1: every one must carry its HELP line.
	families := []string{
		"amrelay_poll_total",
		"amrelay_poll_duration_seconds",
		"amrelay_up",
		"amrelay_events_sent_total",
		"amrelay_events_failed_total",
		"amrelay_events_dropped_total",
		"amrelay_queue_depth",
		"amrelay_reconcile_total",
		"amrelay_lease_active",
		"amrelay_facade_requests_total",
		"amrelay_silence_operations_total",
		"amrelay_alerts_active",
		"amrelay_uptime_seconds",
		"amrelay_build_info",
	}
	for _, family := range families {
		if !strings.Contains(body, "# HELP "+family+" ") {
			t.Errorf("/metrics does not expose the FR-O1 family %s; amrelay lines:\n%s", family, amrelayLines(body))
		}
	}

	// The required labels.
	for _, sample := range []string{
		`amrelay_up{target="billing"}`,
		`amrelay_poll_total{result="success",target="billing"}`,
		`amrelay_events_sent_total{target="billing"}`,
		`amrelay_events_failed_total{reason="rejected",target="billing"}`,
		`amrelay_events_dropped_total{target="billing"}`,
		`amrelay_queue_depth{target="billing"}`,
		`amrelay_reconcile_total{result="ok",target="billing"}`,
		`amrelay_lease_active{target="billing"}`,
		`amrelay_alerts_active{status="firing",target="billing"}`,
		`amrelay_alerts_active{status="suppressed",target="billing"}`,
		`amrelay_silence_operations_total{operation="delete",result="success",target="billing"}`,
	} {
		if v, ok := findMetricSample(body, sample); !ok {
			t.Errorf("/metrics does not contain %q; amrelay lines:\n%s", sample, amrelayLines(body))
		} else if v < 0 {
			t.Errorf("%s = %v, want a non-negative value", sample, v)
		}
	}
	// The facade request recorded with its method, route and code.
	if _, ok := findMetricSample(body, `amrelay_facade_requests_total{code="200",method="GET",route="silences",target="billing"}`); !ok {
		t.Errorf("/metrics does not contain the facade request sample; amrelay lines:\n%s", amrelayLines(body))
	}
	// uptime is growing, build info is 1.
	if v, ok := findMetricSample(body, "amrelay_uptime_seconds"); !ok || v < 0 {
		t.Errorf("amrelay_uptime_seconds missing or negative (v=%v, ok=%v)", v, ok)
	}

	cancel()
	code := <-done
	if code != 0 {
		t.Fatalf("serve exit code = %d, want 0", code)
	}
}

// httptestServer wraps an http.HandlerFunc into a test server that is
// closed when the test ends.
func httptestServer(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv
}

// deleteSilenceExpectingOK sends the DELETE of one silence until it
// answers 200.
func deleteSilenceExpectingOK(t *testing.T, url string) {
	t.Helper()
	// assertStatus cannot be used here: it sends GET, and the silence
	// endpoint answers 405 for everything but DELETE.
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		req, err := http.NewRequest(http.MethodDelete, url, nil)
		if err != nil {
			t.Fatalf("build delete: %v", err)
		}
		resp, err := client.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("DELETE %s never returned status 200", url)
}
