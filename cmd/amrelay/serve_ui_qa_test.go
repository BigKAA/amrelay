// QA tests for the WEB UI at the serve level (FR-W, FR-W8): with the
// default settings the pages answer with the version and the refresh
// interval of the configuration, and telemetry.ui_enabled false answers 404
// for every UI path while the status endpoints and the metrics stay.
package main

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

// uiFetch performs GET and returns status code, headers and body.
func uiFetch(t *testing.T, url string) (int, http.Header, string) {
	t.Helper()
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body of %s: %v", url, err)
	}
	return resp.StatusCode, resp.Header, string(body)
}

// TestServeUIDefaultSettings pins the enabled UI on the live server: the
// targets page carries the binary version and the default refresh interval,
// the static files answer with their content types, and every response
// carries the strict security headers. The status endpoints are part of the
// same server.
func TestServeUIDefaultSettings(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]

	keepURL := newKeepStub(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepURL+`
  api_key: `+qaServeAPIKey+`
targets:
  - name: billing
    urls: ["https://am-billing.example:9093"]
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

	code, header, body := uiFetch(t, telemetryURL+"/")
	if code != http.StatusOK {
		t.Fatalf("/ = %d, want 200", code)
	}
	if ct := header.Get("Content-Type"); !strings.HasPrefix(ct, "text/html; charset=utf-8") {
		t.Errorf("/ Content-Type = %q, want text/html; charset=utf-8", ct)
	}
	if cc := header.Get("Cache-Control"); cc != "no-store" {
		t.Errorf("/ Cache-Control = %q, want no-store", cc)
	}
	if !strings.Contains(header.Get("Content-Security-Policy"), "default-src 'none'") {
		t.Errorf("/ Content-Security-Policy = %q, want the strict policy", header.Get("Content-Security-Policy"))
	}
	if header.Get("X-Content-Type-Options") != "nosniff" || header.Get("Referrer-Policy") != "no-referrer" {
		t.Errorf("/ security headers = %q / %q, want nosniff and no-referrer",
			header.Get("X-Content-Type-Options"), header.Get("Referrer-Policy"))
	}
	// The version is the dev stamp of the test binary, rendered as text in
	// the header; the refresh meta tag carries the default 5s interval.
	if !strings.Contains(body, ">dev<") {
		t.Errorf("/ lost the version text:\n%s", body)
	}
	if !strings.Contains(body, `content="5s"`) {
		t.Errorf("/ lost the refresh meta tag with the default interval:\n%s", body)
	}

	code, header, body = uiFetch(t, telemetryURL+"/static/app.js")
	if code != http.StatusOK {
		t.Fatalf("/static/app.js = %d, want 200", code)
	}
	if ct := header.Get("Content-Type"); !strings.HasPrefix(ct, "text/javascript") {
		t.Errorf("/static/app.js Content-Type = %q, want text/javascript", ct)
	}
	if cc := header.Get("Cache-Control"); cc != "no-cache" {
		t.Errorf("/static/app.js Cache-Control = %q, want no-cache", cc)
	}
	if !strings.Contains(body, "textContent") {
		t.Errorf("/static/app.js body lost the rendering rule:\n%s", body[:200])
	}

	code, header, _ = uiFetch(t, telemetryURL+"/static/style.css")
	if code != http.StatusOK {
		t.Fatalf("/static/style.css = %d, want 200", code)
	}
	if ct := header.Get("Content-Type"); !strings.HasPrefix(ct, "text/css") {
		t.Errorf("/static/style.css Content-Type = %q, want text/css", ct)
	}

	code, _, _ = uiFetch(t, telemetryURL+"/config")
	if code != http.StatusOK {
		t.Errorf("/config = %d, want 200", code)
	}

	// The status endpoints live on the same server, next to the pages.
	code, _, _ = uiFetch(t, telemetryURL+"/api/v1/status/targets")
	if code != http.StatusOK {
		t.Errorf("/api/v1/status/targets = %d, want 200", code)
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

// TestServeUIDisabledKeepsStatusEndpoints pins FR-W8 at the serve level:
// telemetry.ui_enabled false answers 404 for every UI path while the status
// endpoints and the metrics stay.
func TestServeUIDisabledKeepsStatusEndpoints(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]

	keepURL := newKeepStub(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepURL+`
  api_key: `+qaServeAPIKey+`
targets:
  - name: billing
    urls: ["https://am-billing.example:9093"]
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
  ui_enabled: false
`)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan int, 1)
	go func() {
		done <- dispatch(ctx, []string{"--config", path}, io.Discard, io.Discard)
	}()

	telemetryURL := "http://127.0.0.1:" + strconv.Itoa(telemetryPort)
	waitHealthy(t, telemetryURL+"/healthz")

	for _, uiPath := range []string{"/", "/config", "/static/app.js", "/static/style.css"} {
		code, _, _ := uiFetch(t, telemetryURL+uiPath)
		if code != http.StatusNotFound {
			t.Errorf("disabled UI %s = %d, want 404", uiPath, code)
		}
	}

	code, _, _ := uiFetch(t, telemetryURL+"/api/v1/status/targets")
	if code != http.StatusOK {
		t.Errorf("/api/v1/status/targets = %d, want 200 with the UI disabled", code)
	}
	code, _, _ = uiFetch(t, telemetryURL+"/metrics")
	if code != http.StatusOK {
		t.Errorf("/metrics = %d, want 200 with the UI disabled", code)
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
