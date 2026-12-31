// QA tests for the fork-mode silence routes at the serve level: the
// /api/v1 targets endpoint answers 200 behind the configured authentication
// (401 without credentials), the /am facade proxies the target's
// Alertmanager with the target's credentials and never the caller's, and
// classic mode serves none of these routes (FR-S8).
package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// qaSilenceAlertmanagerStub emulates one Alertmanager: the alerts list for
// the poller, a status object for the facade, and request capture for the
// assertions.
type qaSilenceAlertmanagerStub struct {
	srv  *httptest.Server
	mu   sync.Mutex
	reqs []qaCapturedUpstreamRequest
}

// qaCapturedUpstreamRequest is one request the stub saw.
type qaCapturedUpstreamRequest struct {
	method string
	path   string
	header http.Header
}

func newSilenceAlertmanagerStub(t *testing.T) *qaSilenceAlertmanagerStub {
	t.Helper()
	s := &qaSilenceAlertmanagerStub{}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.reqs = append(s.reqs, qaCapturedUpstreamRequest{method: r.Method, path: r.URL.Path, header: r.Header.Clone()})
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v2/alerts":
			_, _ = w.Write([]byte(`[]`))
		case r.URL.Path == "/api/v2/status":
			_, _ = w.Write([]byte(`{"versionInfo":{"version":"qa-stub"}}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *qaSilenceAlertmanagerStub) requests(method, path string) []qaCapturedUpstreamRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []qaCapturedUpstreamRequest
	for _, r := range s.reqs {
		if r.method == method && r.path == path {
			out = append(out, r)
		}
	}
	return out
}

func TestQAServeForkSilenceAPIAndFacade(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]

	keepURL := newKeepStub(t)
	am := newSilenceAlertmanagerStub(t)
	path := writeTempConfig(t, `
mode: fork
keep:
  url: `+keepURL+`
  api_key: `+qaServeAPIKey+`
targets:
  - name: billing
    urls: ["`+am.srv.URL+`"]
    keep:
      provider_id: billing
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
  auth:
    type: bearer
    tokens: ["`+qaBearerToken+`"]
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

	ctx, cancel := context.WithCancel(context.Background())
	sigs := make(chan os.Signal, 1)
	done := make(chan int, 1)
	go func() {
		done <- runServe(ctx, sigs, []string{"--config", path}, io.Discard, io.Discard)
	}()

	telemetryURL := "http://127.0.0.1:" + strconv.Itoa(telemetryPort)
	waitHealthy(t, telemetryURL+"/healthz")

	apiURL := "http://127.0.0.1:" + strconv.Itoa(apiPort)
	client := &http.Client{Timeout: 5 * time.Second}

	// Without a token the silence routes sit behind the same auth middleware
	// as everything else on the API port.
	resp, err := client.Get(apiURL + "/api/v1/targets")
	if err != nil {
		t.Fatalf("GET without a token: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("GET /api/v1/targets without a token: status = %d, want 401", resp.StatusCode)
	}

	// With the token: the targets endpoint answers the Prometheus envelope.
	body := qaGetWithToken(t, client, apiURL+"/api/v1/targets", qaBearerToken, http.StatusOK)
	var envelope struct {
		Status string           `json:"status"`
		Data   []map[string]any `json:"data"`
	}
	if err := json.Unmarshal([]byte(body), &envelope); err != nil {
		t.Fatalf("targets answer %q is not JSON: %v", body, err)
	}
	if envelope.Status != "success" || len(envelope.Data) != 1 || envelope.Data[0]["name"] != "billing" {
		t.Errorf("targets envelope = %+v, want success with the billing target", envelope)
	}

	// The facade proxies the target's Alertmanager. The caller's bearer
	// token must not reach it.
	facadeBody := qaGetWithToken(t, client, apiURL+"/am/billing/api/v2/status", qaBearerToken, http.StatusOK)
	if !strings.Contains(facadeBody, "qa-stub") {
		t.Errorf("facade answer = %q, want the proxied status object", facadeBody)
	}
	sent := am.requests(http.MethodGet, "/api/v2/status")
	if len(sent) != 1 {
		t.Fatalf("upstream status requests = %d, want 1", len(sent))
	}
	if got := sent[0].header.Get("Authorization"); got != "" {
		t.Errorf("the caller's token reached Alertmanager: %q", got)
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

// qaGetWithToken performs one GET with the bearer token and pins the status.
func qaGetWithToken(t *testing.T, client *http.Client, url, token string, want int) string {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("new request %s: %v", url, err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s: %v", url, err)
	}
	if resp.StatusCode != want {
		t.Fatalf("GET %s: status = %d, want %d (body %q)", url, resp.StatusCode, want, raw)
	}
	return string(raw)
}

func TestQAServeClassicServesNoSilenceRoutes(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]

	keepURL := newKeepStub(t)
	am := newSilenceAlertmanagerStub(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepURL+`
  api_key: `+qaServeAPIKey+`
targets:
  - name: billing
    urls: ["`+am.srv.URL+`"]
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

	ctx, cancel := context.WithCancel(context.Background())
	sigs := make(chan os.Signal, 1)
	done := make(chan int, 1)
	go func() {
		done <- runServe(ctx, sigs, []string{"--config", path}, io.Discard, io.Discard)
	}()

	telemetryURL := "http://127.0.0.1:" + strconv.Itoa(telemetryPort)
	waitHealthy(t, telemetryURL+"/healthz")

	apiURL := "http://127.0.0.1:" + strconv.Itoa(apiPort)
	// FR-S8: in classic mode the fork endpoints do not exist; the mux
	// answers its own 404 on both.
	assertStatus(t, apiURL+"/api/v1/targets", http.StatusNotFound)
	assertStatus(t, apiURL+"/am/billing/api/v2/status", http.StatusNotFound)
	// The facade was never mounted: no request reached the Alertmanager.
	if sent := am.requests(http.MethodGet, "/api/v2/status"); len(sent) != 0 {
		t.Errorf("classic mode forwarded %d facade requests, want 0", len(sent))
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
