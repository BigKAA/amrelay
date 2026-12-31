// Independence and shutdown tests for the telemetry server (FR-O2, FR-O3):
// the probes, /metrics and the four status endpoints answer while an API
// handler blocks; readiness flips at once under concurrent status traffic;
// Shutdown lets in-flight requests finish, closes the listener and honors
// the bounded wait.
package server

import (
	"context"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/status"
)

// statusPaths lists every telemetry surface the independence test probes.
var statusPaths = []string{
	"/healthz", "/readyz", "/metrics",
	"/api/v1/status/config", "/api/v1/status/targets",
	"/api/v1/status/runtimeinfo", "/api/v1/status/buildinfo",
}

// TestTelemetryAnswersWhileAPIHandlersBlock extends the independence test to
// the status endpoints: while API handlers block with several requests in
// flight, every telemetry route answers within one second. A shared or
// serializing listener would make the probes hang behind the blocked
// handler and fail the budget.
func TestTelemetryStatusEndpointsAnswerWhileAPIHandlersBlock(t *testing.T) {
	c := status.New(time.Now(), status.Build{
		Version: "t", Commit: "t", BuildDate: "t", GoVersion: "t",
	})
	tel := newTelemetry(t, TelemetryOptions{
		Listen: "127.0.0.1:0", Ready: func() bool { return true }, Collector: c,
	})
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

	for _, path := range statusPaths {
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

// TestReadinessFlipsAtOnceUnderStatusTraffic pins the FR-O2 flip: the
// moment the callback turns false, /readyz answers 503 while liveness stays
// 200 - with concurrent status traffic hammering the same server, so the
// flip cannot hide behind an idle listener.
func TestReadinessFlipsAtOnceUnderStatusTraffic(t *testing.T) {
	var ready atomic.Bool
	ready.Store(true)
	c := status.New(time.Now(), status.Build{GoVersion: "t"})
	tel := newTelemetry(t, TelemetryOptions{
		Listen: "127.0.0.1:0", Ready: ready.Load, Collector: c,
	})
	tel.Start()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tel.Shutdown(ctx)
	})

	base := "http://" + hostPort(tel.Addr())
	stop := make(chan struct{})
	defer close(stop)
	// Background status traffic for the whole test.
	go func() {
		client := &http.Client{Timeout: 5 * time.Second}
		for {
			select {
			case <-stop:
				return
			default:
			}
			resp, err := client.Get(base + "/api/v1/status/targets")
			if err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}
		}
	}()

	ready.Store(false)
	budget := time.Second
	probe := &http.Client{Timeout: budget}

	start := time.Now()
	resp, err := probe.Get(base + "/readyz")
	if err != nil {
		t.Fatalf("/readyz after the flip: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("/readyz after the flip = %d, want 503", resp.StatusCode)
	}
	if elapsed := time.Since(start); elapsed > budget {
		t.Errorf("/readyz answered the flip in %s, want within %s", elapsed, budget)
	}

	code, _ := get(t, probe, base+"/healthz")
	if code != http.StatusOK {
		t.Errorf("/healthz after the flip = %d, want 200 (liveness stays up)", code)
	}
}

// TestTelemetryShutdownLetsInFlightFinishAndClosesListener pins the
// Shutdown contract: the listener closes at once, an in-flight request
// still completes, and Shutdown returns only after it did.
func TestTelemetryShutdownLetsInFlightFinishAndClosesListener(t *testing.T) {
	started := make(chan struct{}, 1)
	tel := newTelemetry(t, TelemetryOptions{Listen: "127.0.0.1:0", Ready: func() bool { return true }})
	tel.server.Handler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		started <- struct{}{}
		time.Sleep(300 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	})
	tel.Start()

	requestDone := make(chan int, 1)
	go func() {
		client := &http.Client{Timeout: 10 * time.Second}
		resp, err := client.Get("http://" + hostPort(tel.Addr()) + "/healthz")
		if err != nil {
			requestDone <- -1
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		requestDone <- resp.StatusCode
	}()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("the in-flight request never reached the handler")
	}

	// The listener closes at the start of Shutdown; the in-flight request
	// finishes afterwards and Shutdown returns only once it did.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	shutdownStart := time.Now()
	err := tel.Shutdown(ctx)
	cancel()
	if err != nil {
		t.Fatalf("Shutdown with an in-flight request returned %v, want nil", err)
	}
	if elapsed := time.Since(shutdownStart); elapsed < 250*time.Millisecond {
		t.Errorf("Shutdown returned after %s, want it to wait for the in-flight request (~300ms)", elapsed)
	}
	select {
	case code := <-requestDone:
		if code != http.StatusOK {
			t.Errorf("in-flight request answered %d, want 200", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the in-flight request never completed across Shutdown")
	}

	// The listener is closed: a fresh connection must be refused.
	if _, err := plainClient().Get("http://" + hostPort(tel.Addr()) + "/healthz"); err == nil {
		t.Error("telemetry still answers after Shutdown")
	}
}

// TestTelemetryShutdownHonorsBoundedWait pins the budget: a handler that
// never finishes makes Shutdown return the context error when the wait
// expires, and the listener stays closed.
func TestTelemetryShutdownHonorsBoundedWait(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	tel := newTelemetry(t, TelemetryOptions{Listen: "127.0.0.1:0", Ready: func() bool { return true }})
	tel.server.Handler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		started <- struct{}{}
		<-release
		w.WriteHeader(http.StatusOK)
	})
	tel.Start()
	t.Cleanup(func() { close(release) })

	go func() {
		client := &http.Client{Timeout: 30 * time.Second}
		resp, err := client.Get("http://" + hostPort(tel.Addr()) + "/healthz")
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	}()
	// Wait until the request is parked inside the handler before the budget
	// starts: a refused connection would make Shutdown return nil for the
	// wrong reason (nothing in flight), and a fixed sleep would flake under
	// load when the request is still on its way.
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("the in-flight request never reached the handler")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := tel.Shutdown(ctx)
	elapsed := time.Since(start)
	if err == nil {
		t.Error("Shutdown returned nil, want the context deadline error while the handler blocks")
	}
	if elapsed > 2*time.Second {
		t.Errorf("Shutdown waited %s, want it to honor the 200ms budget", elapsed)
	}

	// The listener closed even though the wait expired.
	if _, err := plainClient().Get("http://" + hostPort(tel.Addr()) + "/healthz"); err == nil {
		t.Error("telemetry still answers after the bounded Shutdown")
	}
}
