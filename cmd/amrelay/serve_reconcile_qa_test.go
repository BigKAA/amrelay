// QA tests complementing serve_qa_test.go for the reconciliation wiring
// (FR-R): check-config shows the reconcile settings and reports a duplicate
// provider once without leaking the API key, and serve with reconciliation
// enabled queries Keep after the first successful poll and closes an orphan,
// without the disabled-target warning for a configured target.
package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestQACheckConfigReconcileOutputAndDuplicateOnce pins the check-config
// surface of the reconciliation: the redacted output carries the reconcile
// settings and no API key, and a duplicate provider id is reported exactly
// once, also without the secret.
func TestQACheckConfigReconcileOutputAndDuplicateOnce(t *testing.T) {
	t.Run("output shows the reconcile settings", func(t *testing.T) {
		path := writeTempConfig(t, `
mode: classic
keep:
  url: https://keep.example.com
  api_key: qa-check-key-value
  reconcile_interval: 5m
targets:
  - name: billing
    urls: ["https://am-billing.example:9093"]
    keep:
      provider_id: prov-check-1
`)
		out, err := checkConfig([]string{"--config", path})
		if err != nil {
			t.Fatalf("checkConfig: %v", err)
		}
		if !strings.Contains(out, "reconcile_interval: 5m") {
			t.Errorf("check-config output does not show reconcile_interval:\n%s", out)
		}
		if !strings.Contains(out, "reconcile_enabled: true") {
			t.Errorf("check-config output does not show reconcile_enabled:\n%s", out)
		}
		if !strings.Contains(out, "provider_id: prov-check-1") {
			t.Errorf("check-config output does not show the target provider_id:\n%s", out)
		}
		if strings.Contains(out, "qa-check-key-value") {
			t.Errorf("check-config output leaks the api key:\n%s", out)
		}
		if !strings.Contains(out, "api_key: <redacted>") {
			t.Errorf("check-config output does not mask the api key:\n%s", out)
		}
	})

	t.Run("duplicate provider reported once without the secret", func(t *testing.T) {
		path := writeTempConfig(t, `
mode: classic
keep:
  url: https://keep.example.com
  api_key: qa-check-key-value
targets:
  - name: billing
    urls: ["https://am-billing.example:9093"]
    keep:
      provider_id: prov-shared
  - name: ops
    urls: ["https://am-ops.example:9093"]
    keep:
      provider_id: prov-shared
`)
		var out, errOut bytes.Buffer
		code := dispatch(context.Background(), []string{"check-config", "--config", path}, &out, &errOut)
		if code != 1 {
			t.Fatalf("check-config exit code = %d, want 1", code)
		}
		msg := errOut.String()
		if n := strings.Count(msg, "share keep.provider_id"); n != 1 {
			t.Errorf("check-config reports the pair %d times, want exactly 1:\n%s", n, msg)
		}
		if strings.Contains(msg, "qa-check-key-value") {
			t.Errorf("check-config error leaks the api key:\n%s", msg)
		}
	})
}

// qaReconcileKeepStub serves the query endpoint (one orphan fingerprint) and
// records every classic event body.
type qaReconcileKeepStub struct {
	srv         *httptest.Server
	mu          sync.Mutex
	bodies      []string
	queries     atomic.Int64
	fingerprint string
}

func newQAReconcileKeepStub(t *testing.T, orphanFingerprint string) *qaReconcileKeepStub {
	t.Helper()
	k := &qaReconcileKeepStub{fingerprint: orphanFingerprint}
	k.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/alerts/query" {
			k.queries.Add(1)
			// The page carries one alert the tracker holds (matched) and the
			// orphan: with zero matches the FR-R2 guard would skip the step.
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"limit":1000,"offset":0,"count":2,"results":[` +
				`{"fingerprint":"fp-real-1","status":"firing","labels":{"alertname":"RealAlert"},` +
				`"annotations":{},"startsAt":"2026-01-01T12:00:00Z","endsAt":null},` +
				`{"fingerprint":"` + k.fingerprint + `","status":"firing","labels":{"alertname":"Ghost"},` +
				`"annotations":{},"startsAt":"2026-01-01T11:00:00Z","endsAt":null}]}`))
			return
		}
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		k.mu.Lock()
		k.bodies = append(k.bodies, string(body))
		k.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(k.srv.Close)
	return k
}

func (k *qaReconcileKeepStub) eventBodies() []string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([]string(nil), k.bodies...)
}

// waitEventBody polls the recorded event bodies until pred accepts one.
func (k *qaReconcileKeepStub) waitEventBody(t *testing.T, pred func(string) bool) string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, body := range k.eventBodies() {
			if pred(body) {
				return body
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("keep never received the expected event body; last bodies: %v", k.eventBodies())
	return ""
}

// TestQAServeReconcileQueriesKeepAndResolvesOrphan runs serve with the
// reconciliation wired and a provider id set: after the first successful poll
// Keep is queried, the orphan is closed with a resolved event, the ok metric
// is exposed, and no disabled-target warning appears for this target.
func TestQAServeReconcileQueriesKeepAndResolvesOrphan(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]

	keepStub := newQAReconcileKeepStub(t, "fp-ghost-1")

	var amRequests atomic.Int64
	amStub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		amRequests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"labels":{"alertname":"RealAlert","instance":"web-1"},` +
			`"annotations":{"summary":"s"},"startsAt":"2026-01-01T12:00:00Z",` +
			`"status":{"state":"active","silencedBy":[],"inhibitedBy":[]},"fingerprint":"fp-real-1"}]`))
	}))
	t.Cleanup(amStub.Close)

	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepStub.srv.URL+`
  api_key: `+qaServeAPIKey+`
targets:
  - name: billing
    urls: ["`+amStub.URL+`"]
    poll_interval: 20ms
    keep:
      provider_id: prov-serve-1
shutdown_timeout: 2s
log:
  level: debug
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

	buf, restore := captureServeStdout(t)

	ctx, cancel := context.WithCancel(context.Background())
	sigs := make(chan os.Signal, 1)
	done := make(chan int, 1)
	go func() {
		done <- runServe(ctx, sigs, []string{"--config", path}, io.Discard, io.Discard)
	}()

	telemetryURL := "http://127.0.0.1:" + strconv.Itoa(telemetryPort)
	waitHealthy(t, telemetryURL+"/healthz")
	// The relay delivers the firing event of fp-real-1 ...
	waitMetricSample(t, telemetryURL+"/metrics", `amrelay_events_sent_total{target="billing"}`, func(v float64) bool { return v >= 1 })
	// ... and the reconciliation queries Keep for the provider's active set.
	deadline := time.Now().Add(10 * time.Second)
	for keepStub.queries.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if keepStub.queries.Load() == 0 {
		t.Fatal("keep was never queried after the first successful poll")
	}

	// The orphan arrives as a resolved classic webhook event.
	resolved := keepStub.waitEventBody(t, func(body string) bool {
		return strings.Contains(body, `"fp-ghost-1"`) && strings.Contains(body, `"resolved"`)
	})
	if !strings.Contains(resolved, `"fingerprint":"fp-ghost-1"`) {
		t.Errorf("resolved payload does not carry the verbatim orphan fingerprint:\n%s", resolved)
	}
	if !strings.Contains(resolved, `"status":"resolved"`) {
		t.Errorf("resolved payload does not mark the alert resolved:\n%s", resolved)
	}

	waitMetricSample(t, telemetryURL+"/metrics", `amrelay_reconcile_total{result="ok",target="billing"}`, func(v float64) bool { return v >= 1 })

	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("serve exit code = %d, want 0", code)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("serve did not stop after context cancellation")
	}
	restore()

	out := buf.String()
	if strings.Contains(out, "reconciliation disabled for target") {
		t.Errorf("the disabled-target warning was logged for a target with a provider id:\n%s", out)
	}
	if n := amRequests.Load(); n == 0 {
		t.Error("the alertmanager was never polled")
	}
	qaSweepSecrets(t, out, "captured JSON logs")
}
