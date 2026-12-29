// Adversarial independence test (FR-O3): while API handlers block with
// several requests in flight, the telemetry server must keep answering
// health, readiness and metrics probes within one second.
package server

import (
	"context"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

// TestTelemetryAnswersWhileAPIHandlersBlock registers a blocking handler on
// the API mux, keeps several requests to it in flight, and asserts that
// /healthz, /readyz and /metrics on the telemetry server still answer within
// one second. A shared or serializing listener would make the probes hang
// behind the blocked handler and fail the one second budget.
func TestTelemetryAnswersWhileAPIHandlersBlock(t *testing.T) {
	tel := newTelemetry(t, TelemetryOptions{Listen: "127.0.0.1:0", Ready: func() bool { return true }})
	api := newAPI(t, APIOptions{Listen: "127.0.0.1:0"})

	mux, ok := api.Handler().(*http.ServeMux)
	if !ok {
		t.Fatalf("Handler() returned %T, want *http.ServeMux", api.Handler())
	}
	// release gates the handler: requests stay in flight until it is closed.
	release := make(chan struct{})
	const inFlight = 4
	var entered atomic.Int64
	mux.HandleFunc("GET /block", func(w http.ResponseWriter, _ *http.Request) {
		entered.Add(1)
		<-release
		w.WriteHeader(http.StatusOK)
	})

	tel.Start()
	api.Start()
	t.Cleanup(func() {
		close(release) // let blocked handlers finish before shutdown
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = api.Shutdown(ctx)
		_ = tel.Shutdown(ctx)
	})

	// Fire in-flight requests; they block inside the handler.
	for i := 0; i < inFlight; i++ {
		go func() {
			client := &http.Client{Timeout: 30 * time.Second}
			resp, err := client.Get("http://" + hostPort(api.Addr()) + "/block")
			if err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}
		}()
	}

	// Wait until every request is parked inside the handler.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if entered.Load() == inFlight {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := entered.Load(); got != inFlight {
		t.Fatalf("only %d of %d blocking requests entered the handler", got, inFlight)
	}

	// The blocked handler holds long enough to fail any telemetry answer
	// slower than the budget.
	budget := time.Second
	probe := &http.Client{Timeout: budget}
	base := "http://" + hostPort(tel.Addr())

	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		start := time.Now()
		resp, err := probe.Get(base + path)
		if err != nil {
			t.Errorf("telemetry %s failed while API handlers were blocked: %v", path, err)
			continue
		}
		elapsed := time.Since(start)
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			t.Errorf("telemetry %s body read failed: %v", path, readErr)
			continue
		}
		if resp.StatusCode != http.StatusOK {
			t.Errorf("telemetry %s status = %d while API handlers blocked, want 200 (body %q)", path, resp.StatusCode, string(body))
		}
		if elapsed > budget {
			t.Errorf("telemetry %s answered in %s, want within %s", path, elapsed, budget)
		}
	}

	// Sanity: the blocking handler must still be parked after the probes,
	// proving the probes were served while the API really was stuck.
	if got := entered.Load(); got != inFlight {
		t.Fatalf("blocking handler stopped being blocked mid-test: entered=%d", got)
	}
}
