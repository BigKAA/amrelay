// QA test for the ordering of authentication and routing in classic mode:
// with api.auth.type basic the middleware answers 401 before the mux can
// answer 404, so a caller with valid credentials learns that the fork
// routes do not exist, while an unauthenticated caller only learns that the
// server requires authentication (FR-S8 behind authentication).
package main

import (
	"context"
	"io"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"
)

// serveAuthBasicCreds are the fake credentials the test configures; gosec
// calls them hardcoded credentials, they are test values.
const (
	serveAuthUser     = "qa-operator"      //nolint:gosec // fake test value
	serveAuthPassword = "qa-pass-value-71" //nolint:gosec // fake test value
)

// basicAuthGet performs one GET with the configured user and the given
// password and pins the status.
func basicAuthGet(t *testing.T, url, password string, want int) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("new request %s: %v", url, err)
	}
	req.SetBasicAuth(serveAuthUser, password)
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != want {
		t.Errorf("GET %s: status = %d, want %d", url, resp.StatusCode, want)
	}
}

func TestQAServeClassicBasicAuthGuardsTheMissingRoutes(t *testing.T) {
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
  auth:
    type: basic
    users:
      - username: `+serveAuthUser+`
        password: `+serveAuthPassword+`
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

	// Without credentials every API route answers 401 with the basic
	// challenge: authentication happens before routing.
	for _, path := range []string{"/api/v1/targets", "/api/v1/silences", "/am/billing/api/v2/status"} {
		req, err := http.NewRequest(http.MethodGet, apiURL+path, nil)
		if err != nil {
			t.Fatalf("new request %s: %v", path, err)
		}
		client := &http.Client{Timeout: 5 * time.Second}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("GET %s without credentials: status = %d, want 401", path, resp.StatusCode)
		}
		if got := resp.Header.Get("WWW-Authenticate"); got != `Basic realm="amrelay"` {
			t.Errorf("GET %s: WWW-Authenticate = %q, want the basic challenge", path, got)
		}
	}

	// With valid credentials classic mode still serves none of the fork
	// routes: the mux answers its own 404.
	basicAuthGet(t, apiURL+"/api/v1/targets", serveAuthPassword, http.StatusNotFound)
	basicAuthGet(t, apiURL+"/am/billing/api/v2/status", serveAuthPassword, http.StatusNotFound)
	basicAuthGet(t, apiURL+"/api/v1/silences", serveAuthPassword, http.StatusNotFound)

	// Wrong credentials are rejected even on routes that do not exist: the
	// 404 never leaks that the path shape is special.
	basicAuthGet(t, apiURL+"/am/billing/api/v2/status", "wrong-password", http.StatusUnauthorized)

	// Nothing reached the Alertmanager stub in classic mode.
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
