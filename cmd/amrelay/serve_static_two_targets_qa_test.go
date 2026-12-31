// QA test for the serve wiring in static mode with two targets where the
// replica owns exactly one: the lease gauge marks the owned target 1 and the
// other 0, the polls and the reconciliation step run for the owned target
// only, and the unowned target's Alertmanager never sees a request.
package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// qaKeepQueryStub answers the reconciliation query with the fingerprint of
// the relayed billing alert (a match, so the step resolves to ok) and 202 on
// everything else.
func qaKeepQueryStub(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/alerts/query" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"count":1,"results":[{"fingerprint":"fp-coord-1","status":"firing",` +
				`"labels":{"alertname":"CoordinationAlert"},"annotations":{},` +
				`"startsAt":"2026-01-01T12:00:00Z","endsAt":null}]}`))
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// qaReconcileTotalSum sums the amrelay_reconcile_total samples of one target
// across all result labels in a /metrics body.
func qaReconcileTotalSum(body, target string) float64 {
	sum := 0.0
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, "amrelay_reconcile_total{") {
			continue
		}
		if !strings.Contains(line, `target="`+target+`"`) {
			continue
		}
		raw := line[strings.LastIndexByte(line, ' ')+1:]
		if v, err := strconv.ParseFloat(raw, 64); err == nil {
			sum += v
		}
	}
	return sum
}

// TestQAServeStaticTwoTargetsOneOwner: billing is in shard 1 of 2 and
// network in shard 0 (the reference values are pinned in the coordination
// package), so a replica with shard_index 1 owns billing only - exactly one
// lease series is 1, the polls and the reconciliation metrics grow for
// billing only, and the network Alertmanager stays silent.
func TestQAServeStaticTwoTargetsOneOwner(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]

	billing, billingRequests := qaCountingAlertsStub(t)
	network, networkRequests := qaCountingAlertsStub(t)
	keepURL := qaKeepQueryStub(t)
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
    urls: ["`+billing.URL+`"]
    poll_interval: 20ms
    keep:
      provider_id: prov-qa-billing
  - name: network
    urls: ["`+network.URL+`"]
    poll_interval: 20ms
    keep:
      provider_id: prov-qa-network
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

	// The lease gauge marks exactly the owned target.
	waitMetricSample(t, telemetryURL+"/metrics", `amrelay_lease_active{target="billing"}`, func(v float64) bool { return v == 1 })
	assertMetricSample(t, telemetryURL+"/metrics", `amrelay_lease_active{target="network"}`, 0)

	// The owned target polls; the unowned one never does.
	waitMetricSample(t, telemetryURL+"/metrics", `amrelay_up{target="billing"}`, func(v float64) bool { return v == 1 })
	assertMetricSample(t, telemetryURL+"/metrics", `amrelay_up{target="network"}`, 0)
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if n := networkRequests.Load(); n != 0 {
			t.Fatalf("the network stub served %d requests, want 0: shard 1 of 2 does not own network", n)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if n := billingRequests.Load(); n == 0 {
		t.Fatal("the billing stub served no requests, want the polls of the owned target")
	}

	// The reconciliation step runs for the owned target only: some result
	// series grows for billing while every network series stays at 0.
	body := fetchMetricsBody(t, telemetryURL+"/metrics")
	if qaReconcileTotalSum(body, "network") != 0 {
		t.Fatalf("the network reconcile series moved: %s", body)
	}
	waitReconcileTotal(t, telemetryURL+"/metrics", "billing")
	assertMetricSample(t, telemetryURL+"/metrics", `amrelay_up{target="network"}`, 0)

	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("serve exit code = %d, want 0", code)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("serve did not stop after context cancellation")
	}
	if n := networkRequests.Load(); n != 0 {
		t.Fatalf("the network stub served %d requests in total, want 0", n)
	}
}

// assertMetricSample fetches /metrics once and requires the sample with the
// given name and labels to carry exactly the wanted value.
func assertMetricSample(t *testing.T, url, nameAndLabels string, want float64) {
	t.Helper()
	body := fetchMetricsBody(t, url)
	v, found := findMetricSample(body, nameAndLabels)
	if !found {
		t.Fatalf("metric %q is not exposed; body:\n%s", nameAndLabels, body)
	}
	if v != want {
		t.Fatalf("metric %q = %v, want %v", nameAndLabels, v, want)
	}
}

// waitReconcileTotal waits until some amrelay_reconcile_total result series
// of the target grew past zero.
func waitReconcileTotal(t *testing.T, url, target string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var body string
	for time.Now().Before(deadline) {
		body = fetchMetricsBody(t, url)
		if qaReconcileTotalSum(body, target) >= 1 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("amrelay_reconcile_total{target=%q} never grew past zero within 10s; last body:\n%s", target, body)
}
