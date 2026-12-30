// QA tests complementing main_test.go at the serve level: secret-free logs in
// both formats across every Keep failure shape (section 7), the SIGTERM
// contract of acceptance 14 (readiness 503 at once, liveness up, the event
// queue drained) and the exposition of the failed and dropped dispatcher
// metric families with their documented help, type and labels (FR-O1).
package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// qaServeAPIKey and friends are fake secrets for the serve-level sweeps;
// gosec calls them hardcoded credentials, they are test values.
const (
	qaServeAPIKey     = "qa-serve-keep-key-7788"     //nolint:gosec // fake test value
	qaServeBodyHint   = "qa-serve-keep-body-9051"    //nolint:gosec // fake test value
	qaServeHeaderHint = "qa-serve-header-value-4470" //nolint:gosec // fake test value
)

// qaSyncBuffer is a thread-safe buffer for serve log output written while the
// test polls it.
type qaSyncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *qaSyncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *qaSyncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// captureServeStdout redirects os.Stdout into a buffer for the duration of a
// serve run. runServe builds its logger on os.Stdout at startup, so the swap
// must happen before it starts. The returned restore is idempotent; the test
// must stay serial while the swap is in place.
func captureServeStdout(t *testing.T) (*qaSyncBuffer, func()) {
	t.Helper()
	pipeR, pipeW, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	saved := os.Stdout
	os.Stdout = pipeW

	buf := &qaSyncBuffer{}
	done := make(chan struct{})
	go func() {
		_, _ = io.Copy(buf, pipeR)
		close(done)
	}()

	var once sync.Once
	restore := func() {
		once.Do(func() {
			os.Stdout = saved
			_ = pipeW.Close()
			<-done
			_ = pipeR.Close()
		})
	}
	t.Cleanup(restore)
	return buf, restore
}

// qaWaitForCapture polls the captured output until it contains the fragment.
func qaWaitForCapture(t *testing.T, buf *qaSyncBuffer, fragment string) string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if out := buf.String(); strings.Contains(out, fragment) {
			return out
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("captured output never contained %q; last output:\n%s", fragment, buf.String())
	return ""
}

// qaAlternatingAlertsStub serves one alert whose annotation changes on every
// poll, so every poll produces a content-change event for the dispatcher.
func qaAlternatingAlertsStub(t *testing.T) *httptest.Server {
	t.Helper()
	return qaBoundedAlternatingAlertsStub(t, 0)
}

// qaBoundedAlternatingAlertsStub serves one alert whose annotation changes on
// every poll for the first changePolls polls and stays constant afterwards,
// so the event stream stops and the queue settles. changePolls <= 0 means
// unbounded.
func qaBoundedAlternatingAlertsStub(t *testing.T, changePolls int64) *httptest.Server {
	t.Helper()
	var n atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		k := n.Add(1)
		if changePolls > 0 && k > changePolls {
			k = changePolls
		}
		body := fmt.Sprintf(`[{"labels":{"alertname":"OutageAlert","instance":"web-1"},`+
			`"annotations":{"summary":"s-%d"},"startsAt":"2026-01-01T12:00:00Z",`+
			`"status":{"state":"active","silencedBy":[],"inhibitedBy":[]},"fingerprint":"fp-outage-1"}]`, k)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// qaSweepSecrets fails the test when any fake secret appears in the text.
func qaSweepSecrets(t *testing.T, text, where string) {
	t.Helper()
	for _, secret := range []string{qaServeAPIKey, qaServeBodyHint, qaServeHeaderHint} {
		if strings.Contains(text, secret) {
			t.Errorf("%s leaks the secret %q", where, secret)
		}
	}
}

// TestQAServeKeepOutageLogsStaySecretFree runs serve against a Keep that
// cycles through failure shapes - a 500 with a secret body, 401, a redirect,
// a garbage 2xx body, a hanging answer - and then recovers. Every failure is
// logged; neither the API key nor the response body appears anywhere in the
// captured JSON logs.
func TestQAServeKeepOutageLogsStaySecretFree(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]

	var n atomic.Int64
	var kindMu sync.Mutex
	kinds := map[string]int{}
	record := func(kind string) {
		kindMu.Lock()
		kinds[kind]++
		kindMu.Unlock()
	}
	keepStub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch n.Add(1) {
		case 1:
			record("500")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"` + qaServeBodyHint + `"}`))
		case 2:
			record("401")
			w.WriteHeader(http.StatusUnauthorized)
		case 3:
			record("302")
			http.Redirect(w, r, "/login", http.StatusFound)
		case 4:
			record("garbage")
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte("<html>not json</html>"))
		case 5:
			record("hang")
			select {
			case <-time.After(400 * time.Millisecond):
			case <-r.Context().Done():
			}
			w.WriteHeader(http.StatusAccepted)
		default:
			record("ok")
			w.WriteHeader(http.StatusAccepted)
		}
	}))
	t.Cleanup(keepStub.Close)

	am := qaAlternatingAlertsStub(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepStub.URL+`
  api_key: `+qaServeAPIKey+`
targets:
  - name: billing
    urls: ["`+am.URL+`"]
    poll_interval: 20ms
    headers:
      X-Trace: `+qaServeHeaderHint+`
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
	waitMetricSample(t, telemetryURL+"/metrics", `amrelay_events_sent_total{target="billing"}`, func(v float64) bool { return v >= 1 })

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

	kindMu.Lock()
	seen := make(map[string]int, len(kinds))
	for k, v := range kinds {
		seen[k] = v
	}
	kindMu.Unlock()
	for _, kind := range []string{"500", "401", "302", "garbage", "hang", "ok"} {
		if seen[kind] < 1 {
			t.Errorf("the Keep stub never answered with %s; kinds seen: %v", kind, seen)
		}
	}

	out := buf.String()
	if !strings.Contains(out, "keep send failed; retrying") {
		t.Errorf("the captured logs do not contain the retry warning of the outage:\n%s", out)
	}
	qaSweepSecrets(t, out, "captured JSON logs")
}

// TestQAServeKeepRefusedAndBadTLSLogsStaySecretFree runs serve against a
// closed port and against an untrusted TLS endpoint and checks the captured
// logs (text and JSON formats) for secrets.
func TestQAServeKeepRefusedAndBadTLSLogsStaySecretFree(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	refusedURL := "http://" + ln.Addr().String()
	_ = ln.Close()

	tlsStub := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(tlsStub.Close)

	cases := []struct {
		name    string
		keepURL string
		format  string
	}{
		{name: "connection refused json", keepURL: refusedURL, format: "json"},
		{name: "connection refused text", keepURL: refusedURL, format: "text"},
		{name: "bad tls json", keepURL: tlsStub.URL, format: "json"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ports := reservePorts(t, 2)
			telemetryPort, apiPort := ports[0], ports[1]
			am := qaAlternatingAlertsStub(t)

			path := writeTempConfig(t, `
mode: classic
keep:
  url: `+tc.keepURL+`
  api_key: `+qaServeAPIKey+`
targets:
  - name: billing
    urls: ["`+am.URL+`"]
    poll_interval: 20ms
shutdown_timeout: 2s
log:
  level: debug
  format: `+tc.format+`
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

			// The failure must actually be logged before the sweep.
			out := qaWaitForCapture(t, buf, "keep send failed; retrying")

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
			qaSweepSecrets(t, buf.String(), "captured "+tc.format+" logs")
			qaSweepSecrets(t, out, "captured "+tc.format+" logs")
		})
	}
}

// qaIncrementalAlertsStub serves a growing alert list: poll n carries n
// alerts for the first three polls and the full set afterwards. Every new
// alert is one appearance event, so the first three polls produce three
// batches and nothing changes later.
func qaIncrementalAlertsStub(t *testing.T) *httptest.Server {
	t.Helper()
	var n atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		k := int(n.Add(1))
		if k > 3 {
			k = 3
		}
		var b strings.Builder
		b.WriteString("[")
		for i := 1; i <= k; i++ {
			if i > 1 {
				b.WriteString(",")
			}
			_, _ = fmt.Fprintf(&b, `{"labels":{"alertname":"SigtermAlert","instance":"web-%d"},`+
				`"annotations":{"summary":"s"},"startsAt":"2026-01-01T12:00:00Z",`+
				`"status":{"state":"active","silencedBy":[],"inhibitedBy":[]},"fingerprint":"fp-sigterm-%d"}`, i, i)
		}
		b.WriteString("]")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(b.String()))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestQAServeSigtermReadinessFlipsAndQueueDrains pins acceptance 14: on
// SIGTERM readiness answers 503 at once while liveness stays up, and the
// event batches queued while Keep was unreachable are delivered before the
// process exits 0.
func TestQAServeSigtermReadinessFlipsAndQueueDrains(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]

	am := qaIncrementalAlertsStub(t)

	// Keep holds the first request until the test releases it; every answer
	// is 202.
	release := make(chan struct{})
	var requests atomic.Int64
	keepStub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(keepStub.Close)

	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepStub.URL+`
  api_key: `+qaServeAPIKey+`
targets:
  - name: billing
    urls: ["`+am.URL+`"]
    poll_interval: 20ms
resolve_after: 1
shutdown_timeout: 10s
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

	telemetryURL := "http://127.0.0.1:" + strconv.Itoa(telemetryPort)

	done := make(chan int, 1)
	go func() {
		done <- dispatch(context.Background(), []string{"--config", path}, io.Discard, io.Discard)
	}()

	waitHealthy(t, telemetryURL+"/healthz")
	assertStatus(t, telemetryURL+"/readyz", http.StatusOK)

	// Batches 2 and 3 must be queued behind the held first request before
	// the signal, so the drain has real work.
	waitMetricSample(t, telemetryURL+"/metrics", `amrelay_queue_depth{target="billing"}`, func(v float64) bool { return v >= 2 })

	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}

	// Readiness flips at once; liveness stays up.
	assertStatus(t, telemetryURL+"/readyz", http.StatusServiceUnavailable)
	assertStatus(t, telemetryURL+"/healthz", http.StatusOK)

	// Keep comes back: the held request and both queued batches go out.
	close(release)
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("serve exit code = %d, want 0 after the drained shutdown", code)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("serve did not exit after the drained SIGTERM shutdown")
	}

	if got := requests.Load(); got != 3 {
		t.Errorf("Keep received %d requests, want the held batch plus the two queued ones (3)", got)
	}
}

// TestQAServeMetricsFailedDroppedFamiliesAndNoSecrets exercises a failing
// Keep with a one-slot queue and pins the exposition of all four dispatcher
// metric families on /metrics: exact HELP and TYPE lines, the documented
// label sets with values, and no API key anywhere in the output.
func TestQAServeMetricsFailedDroppedFamiliesAndNoSecrets(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]

	release := make(chan struct{})
	var n atomic.Int64
	keepStub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch n.Add(1) {
		case 1:
			w.WriteHeader(http.StatusUnauthorized) // the first event is rejected
		case 2:
			select {
			case <-release:
			case <-r.Context().Done():
			}
			w.WriteHeader(http.StatusAccepted)
		default:
			w.WriteHeader(http.StatusAccepted)
		}
	}))
	t.Cleanup(keepStub.Close)

	am := qaBoundedAlternatingAlertsStub(t, 30)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepStub.URL+`
  api_key: `+qaServeAPIKey+`
targets:
  - name: billing
    urls: ["`+am.URL+`"]
    poll_interval: 20ms
queue_size: 1
shutdown_timeout: 5s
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

	// The first event is rejected permanently ...
	waitMetricSample(t, telemetryURL+"/metrics",
		`amrelay_events_failed_total{reason="rejected",target="billing"}`, func(v float64) bool { return v >= 1 })
	// ... the second is held in flight, the third fills the one slot and the
	// rest drop on overflow.
	waitMetricSample(t, telemetryURL+"/metrics",
		`amrelay_events_dropped_total{target="billing"}`, func(v float64) bool { return v >= 1 })

	close(release)
	waitMetricSample(t, telemetryURL+"/metrics",
		`amrelay_events_sent_total{target="billing"}`, func(v float64) bool { return v >= 2 })

	body := fetchMetricsBody(t, telemetryURL+"/metrics")

	wantHelp := map[string]string{
		"amrelay_events_sent_total":    "Events delivered to Keep per target.",
		"amrelay_events_failed_total":  "Failed events per target by reason: error counts failed attempts that are retried (an event can be counted several times before it is delivered); rejected and shutdown count events lost for good.",
		"amrelay_events_dropped_total": "Events dropped on queue overflow per target: the incoming batch did not fit the queue and was dropped whole.",
		"amrelay_queue_depth":          "Events currently queued per target.",
	}
	wantType := map[string]string{
		"amrelay_events_sent_total":    "counter",
		"amrelay_events_failed_total":  "counter",
		"amrelay_events_dropped_total": "counter",
		"amrelay_queue_depth":          "gauge",
	}
	for name, help := range wantHelp {
		want := fmt.Sprintf("# HELP %s %s", name, help)
		if !strings.Contains(body, want+"\n") {
			t.Errorf("/metrics does not contain the exact help line:\n%s", want)
		}
		wantTyped := fmt.Sprintf("# TYPE %s %s", name, wantType[name])
		if !strings.Contains(body, wantTyped+"\n") {
			t.Errorf("/metrics does not contain the exact type line %q", wantTyped)
		}
	}

	for _, sample := range []string{
		`amrelay_events_sent_total{target="billing"}`,
		`amrelay_events_failed_total{reason="rejected",target="billing"}`,
		`amrelay_events_dropped_total{target="billing"}`,
		`amrelay_queue_depth{target="billing"}`,
	} {
		if v, ok := findMetricSample(body, sample); !ok {
			t.Errorf("/metrics does not contain the sample line %q; body:\n%s", sample, body)
		} else if v < 0 {
			t.Errorf("sample %q = %v, want a non-negative value", sample, v)
		}
	}
	// The depth sample is back to 0 after the drain. The poll stream may still
	// be producing (a later poll re-enqueues after `sent >= 2`), so a single
	// scrape can read 1 transiently between Enqueue and the pop: wait for a 0
	// reading instead of trusting one scrape.
	waitMetricSample(t, telemetryURL+"/metrics",
		`amrelay_queue_depth{target="billing"}`, func(v float64) bool { return v == 0 })
	// The sent and dropped families carry no reason label.
	if _, ok := findMetricSample(body, `amrelay_events_sent_total{reason="rejected",target="billing"}`); ok {
		t.Error("the sent family carries a reason label, want none")
	}
	if _, ok := findMetricSample(body, `amrelay_events_dropped_total{reason="rejected",target="billing"}`); ok {
		t.Error("the dropped family carries a reason label, want none")
	}

	qaSweepSecrets(t, body, "/metrics exposition")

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

// TestQAServeReconcileDisabledWithoutProviderID pins the FR-R3 startup
// behavior of the wiring: a target without keep.provider_id gets one
// "reconciliation disabled" warning line, the relay keeps delivering events,
// and no /alerts/query request is ever sent to Keep for that target.
func TestQAServeReconcileDisabledWithoutProviderID(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]

	var eventRequests, queryRequests atomic.Int64
	keepStub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/alerts/query" {
			queryRequests.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"limit":1000,"offset":0,"count":0,"results":[]}`))
			return
		}
		eventRequests.Add(1)
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(keepStub.Close)

	am := qaAlternatingAlertsStub(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepStub.URL+`
  api_key: `+qaServeAPIKey+`
targets:
  - name: billing
    urls: ["`+am.URL+`"]
    poll_interval: 20ms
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
	// The relay is delivering: the poll loop (and with it the wired
	// reconciliation hook) runs its successful polls.
	waitMetricSample(t, telemetryURL+"/metrics", `amrelay_events_sent_total{target="billing"}`, func(v float64) bool { return v >= 1 })

	out := qaWaitForCapture(t, buf, "reconciliation disabled for target")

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

	if n := queryRequests.Load(); n != 0 {
		t.Errorf("Keep received %d query requests, want 0 for a target without keep.provider_id", n)
	}
	if n := eventRequests.Load(); n == 0 {
		t.Error("Keep received no event requests; the relay itself must keep working")
	}
	qaSweepSecrets(t, out, "captured JSON logs")
	qaSweepSecrets(t, buf.String(), "captured JSON logs")
}
