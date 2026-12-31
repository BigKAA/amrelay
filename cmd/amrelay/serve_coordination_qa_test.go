// QA tests for the replica coordination wiring at the serve level: the
// static shard that does not own the target polls nothing and stays ready,
// the owning shard polls, and check-config prints the coordination section
// with its identity (acceptance scenario 9 groundwork, FR-O2).
package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// qaCountingAlertsStub serves one active alert and counts every request.
func qaCountingAlertsStub(t *testing.T) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"labels":{"alertname":"CoordinationAlert","instance":"web-1"},` +
			`"annotations":{"summary":"s"},"startsAt":"2026-01-01T12:00:00Z",` +
			`"status":{"state":"active","silencedBy":[],"inhibitedBy":[]},"fingerprint":"fp-coord-1"}]`))
	}))
	t.Cleanup(srv.Close)
	return srv, &requests
}

// The target name billing hashes into shard 1 of 2 (the reference value is
// pinned in the coordination package tests): shard 0 owns nothing here.
func TestQAServeStaticShardNotOwningPollsNothing(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]

	am, requests := qaCountingAlertsStub(t)
	keepURL := newKeepStub(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepURL+`
  api_key: `+qaServeAPIKey+`
coordination:
  type: static
  shard_index: 0
  shard_count: 2
targets:
  - name: billing
    urls: ["`+am.URL+`"]
    poll_interval: 20ms
shutdown_timeout: 3s
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

	telemetryURL := "http://127.0.0.1:" + strconv.Itoa(telemetryPort)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() {
		done <- runServe(ctx, make(chan os.Signal, 1), []string{"--config", path}, io.Discard, io.Discard)
	}()

	// Readiness answers 200 once telemetry is up and the coordination
	// channel is established; for static that is the start of Run, so the
	// probe turns ready without any poll having happened.
	waitHealthy(t, telemetryURL+"/healthz")
	assertStatus(t, telemetryURL+"/readyz", http.StatusOK)

	// Give the poller ample time to misbehave: an uncoordinated poller
	// would have polled dozens of times in this window.
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if n := requests.Load(); n != 0 {
			t.Fatalf("the stub served %d requests, want 0: shard 0 of 2 does not own billing", n)
		}
		time.Sleep(20 * time.Millisecond)
	}

	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("serve exit code = %d, want 0", code)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("serve did not stop after context cancellation")
	}
	if n := requests.Load(); n != 0 {
		t.Fatalf("the stub served %d requests in total, want 0", n)
	}
}

// billing is in shard 1 of 2, so this replica owns it and the polls flow.
func TestQAServeStaticShardOwningPolls(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]

	am, _ := qaCountingAlertsStub(t)
	keepURL := newKeepStub(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepURL+`
  api_key: `+qaServeAPIKey+`
coordination:
  type: static
  shard_index: 1
  shard_count: 2
targets:
  - name: billing
    urls: ["`+am.URL+`"]
    poll_interval: 20ms
shutdown_timeout: 3s
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

	telemetryURL := "http://127.0.0.1:" + strconv.Itoa(telemetryPort)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() {
		done <- runServe(ctx, make(chan os.Signal, 1), []string{"--config", path}, io.Discard, io.Discard)
	}()

	waitHealthy(t, telemetryURL+"/healthz")
	waitMetricSample(t, telemetryURL+"/metrics", `amrelay_lease_active{target="billing"}`, func(v float64) bool { return v == 1 })
	waitMetricSample(t, telemetryURL+"/metrics", `amrelay_up{target="billing"}`, func(v float64) bool { return v == 1 })

	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("serve exit code = %d, want 0", code)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("serve did not stop after context cancellation")
	}
}

// coordination.type: k8s outside a Kubernetes cluster cannot build the
// in-cluster client: serve exits with code 1 through the generic
// cannot-start path and the log names the coordinator and the client
// problem (FR-H2 startup contract).
func TestQAServeK8sOutsideClusterFails(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]
	path := writeTempConfig(t, `
mode: classic
keep:
  url: https://keep.example.com
  api_key: `+qaServeAPIKey+`
coordination:
  type: k8s
  namespace: amrelay-test
  identity: qa-k8s-replica
targets:
  - name: billing
    urls: ["https://am.example:9093"]
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

	// runServe logs through slog on stdout (the failStart error record);
	// capture the stream so the assertion can check that the failure names
	// the coordinator.
	oldStdout := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	os.Stdout = w
	code := runServe(context.Background(), make(chan os.Signal, 1), []string{"--config", path}, io.Discard, io.Discard)
	os.Stdout = oldStdout
	_ = w.Close()
	logOutput, _ := io.ReadAll(r)
	_ = r.Close()

	if code != 1 {
		t.Fatalf("serve exit code = %d, want 1 for k8s coordination outside a cluster", code)
	}
	if !strings.Contains(string(logOutput), "cannot start coordinator") {
		t.Errorf("serve log does not name the coordinator:\n%s", logOutput)
	}
	if !strings.Contains(string(logOutput), "kubernetes client") {
		t.Errorf("serve log does not name the kubernetes client problem:\n%s", logOutput)
	}
}

func TestQACheckConfigPrintsCoordinationIdentity(t *testing.T) {
	// With an identity set, the effective configuration prints it.
	path := writeTempConfig(t, `
mode: classic
keep:
  url: https://keep.example.com
  api_key: keep-secret-value
coordination:
  type: static
  identity: qa-coord-replica
  shard_index: 1
  shard_count: 2
targets:
  - name: billing
    urls: ["https://am.example:9093"]
`)
	out, err := checkConfig([]string{"--config", path})
	if err != nil {
		t.Fatalf("checkConfig: %v", err)
	}
	for _, fragment := range []string{"coordination:", "type: static", "identity: qa-coord-replica", "shard_index: 1", "shard_count: 2"} {
		if !strings.Contains(out, fragment) {
			t.Errorf("check-config output lost %q:\n%s", fragment, out)
		}
	}

	// Without an identity the hostname default fills the section.
	path = writeTempConfig(t, `
mode: classic
keep:
  url: https://keep.example.com
  api_key: keep-secret-value
targets:
  - name: billing
    urls: ["https://am.example:9093"]
`)
	out, err = checkConfig([]string{"--config", path})
	if err != nil {
		t.Fatalf("checkConfig: %v", err)
	}
	if !strings.Contains(out, "coordination:") || !strings.Contains(out, "identity: ") {
		t.Errorf("check-config output lost the coordination section with its identity default:\n%s", out)
	}
}
