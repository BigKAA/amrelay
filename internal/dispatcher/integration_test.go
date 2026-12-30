// Integration tests for the dispatcher against an httptest Keep emulator
// through the real keep client: request shape, status handling, retry and
// recovery behavior.
package dispatcher

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/config"
	"github.com/BigKAA/amrelay/internal/state"
)

// keepRequest is one recorded request of the Keep emulator.
type keepRequest struct {
	method    string
	path      string
	query     url.Values
	apiKey    string
	userAgent string
	accept    string
	body      string
}

// keepRecorder records the requests the emulator receives and answers with a
// scriptable status: the first failFirst requests get failStatus, everything
// later gets status.
type keepRecorder struct {
	mu         sync.Mutex
	seen       int
	requests   []keepRequest
	status     int
	failFirst  int
	failStatus int
}

// newKeepRecorder starts the emulator and returns the recorder.
func newKeepRecorder(t *testing.T, status int) (*keepRecorder, *http.Server) {
	t.Helper()
	rec := &keepRecorder{status: status}
	srv := &http.Server{Handler: rec.handler()} //nolint:gosec // a test server with generous timeouts is fine
	return rec, srv
}

func (k *keepRecorder) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req := keepRequest{
			method:    r.Method,
			path:      r.URL.Path,
			query:     r.URL.Query(),
			apiKey:    r.Header.Get("X-API-KEY"),
			userAgent: r.Header.Get("User-Agent"),
			accept:    r.Header.Get("Accept"),
		}
		raw, _ := io.ReadAll(r.Body)
		req.body = string(raw)

		k.mu.Lock()
		index := k.seen
		k.seen++
		k.requests = append(k.requests, req)
		failFirst, failStatus, status := k.failFirst, k.failStatus, k.status
		k.mu.Unlock()

		code := status
		if index < failFirst {
			code = failStatus
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_, _ = w.Write([]byte("{}"))
	})
}

// count returns the number of recorded requests.
func (k *keepRecorder) count() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.requests)
}

// request returns the i-th recorded request.
func (k *keepRecorder) request(i int) keepRequest {
	k.mu.Lock()
	defer k.mu.Unlock()
	if i >= len(k.requests) {
		return keepRequest{}
	}
	return k.requests[i]
}

// setAnswer switches the emulator to answer every later request with status.
func (k *keepRecorder) setAnswer(status int) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.status = status
}

// serveOn starts the emulator on the given listener.
func serveOn(t *testing.T, srv *http.Server, ln net.Listener) {
	t.Helper()
	go func() { _ = srv.Serve(ln) }() //nolint:gosec // Serve errors are irrelevant for the test listener
	t.Cleanup(func() { _ = srv.Close() })
}

// decodedWebhook is the decoded webhook payload of a recorded request.
type decodedWebhook struct {
	Version string `json:"version"`
	Status  string `json:"status"`
	Alerts  []struct {
		Status      string            `json:"status"`
		Labels      map[string]string `json:"labels"`
		Annotations map[string]string `json:"annotations"`
		StartsAt    string            `json:"startsAt"`
		EndsAt      *string           `json:"endsAt"`
		Fingerprint string            `json:"fingerprint"`
	} `json:"alerts"`
}

// decodeWebhook decodes the body of a recorded request.
func decodeWebhook(t *testing.T, body string) decodedWebhook {
	t.Helper()
	var decoded decodedWebhook
	if err := json.Unmarshal([]byte(body), &decoded); err != nil {
		t.Fatalf("decode webhook body: %v\nbody: %s", err, body)
	}
	return decoded
}

// TestIntegrationDelivery checks the full request shape and the payload of
// the classic delivery against the emulator: one POST per batch, in order,
// with the provider query parameters, the API key header and the webhook
// body.
func TestIntegrationDelivery(t *testing.T) {
	t.Parallel()
	rec, srv := newKeepRecorder(t, http.StatusAccepted)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	serveOn(t, srv, ln)

	cfg := testConfig("http://"+ln.Addr().String(), 10, "billing")
	cfg.Targets[0].Keep = config.TargetKeep{ProviderID: "prov-1", ProviderName: "Prometheus Prod"}
	d, _ := newDispatcher(t, Options{Config: cfg, UserAgent: "amrelay/test"})
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1", "fp-2")) {
		t.Fatal("enqueue batch 1 failed")
	}
	if !d.Enqueue("billing", batch(state.StatusResolved, "fp-3")) {
		t.Fatal("enqueue batch 2 failed")
	}

	waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 3 && s.QueueDepth == 0 })

	if rec.count() != 2 {
		t.Fatalf("requests = %d, want one per batch (2)", rec.count())
	}
	first := rec.request(0)
	if first.method != http.MethodPost {
		t.Errorf("method = %s, want POST", first.method)
	}
	if first.path != "/alerts/event/prometheus" {
		t.Errorf("path = %s, want /alerts/event/prometheus", first.path)
	}
	if got := first.query.Get("provider_id"); got != "prov-1" {
		t.Errorf("provider_id = %q, want prov-1", got)
	}
	if got := first.query.Get("provider_name"); got != "Prometheus Prod" {
		t.Errorf("provider_name = %q, want \"Prometheus Prod\"", got)
	}
	if first.apiKey != "keep-key" {
		t.Errorf("X-API-KEY = %q, want the configured key", first.apiKey)
	}
	if first.userAgent != "amrelay/test" {
		t.Errorf("User-Agent = %q, want amrelay/test", first.userAgent)
	}
	if first.accept != "application/json" {
		t.Errorf("Accept = %q, want application/json", first.accept)
	}

	decoded := decodeWebhook(t, first.body)
	if decoded.Version != "4" {
		t.Errorf("version = %q, want \"4\"", decoded.Version)
	}
	if decoded.Status != "firing" {
		t.Errorf("top-level status = %q, want firing", decoded.Status)
	}
	if len(decoded.Alerts) != 2 {
		t.Fatalf("alerts = %d, want 2", len(decoded.Alerts))
	}
	if decoded.Alerts[0].Status != "firing" || decoded.Alerts[0].Fingerprint != "fp-1" {
		t.Errorf("alerts[0] = %+v, want the firing fp-1 alert", decoded.Alerts[0])
	}
	if decoded.Alerts[1].Fingerprint != "fp-2" {
		t.Errorf("alerts[1] = %+v, want fp-2", decoded.Alerts[1])
	}

	second := decodeWebhook(t, rec.request(1).body)
	if second.Status != "resolved" {
		t.Errorf("second top-level status = %q, want resolved", second.Status)
	}
	if len(second.Alerts) != 1 || second.Alerts[0].Status != "resolved" || second.Alerts[0].Fingerprint != "fp-3" {
		t.Fatalf("second payload alerts = %+v, want the resolved fp-3 alert", second.Alerts)
	}
}

// TestIntegrationPermanentRejection checks the 401 path over the real
// client: no retry, the batch is lost with reason rejected, and the worker
// delivers the next batch once Keep accepts again.
func TestIntegrationPermanentRejection(t *testing.T) {
	t.Parallel()
	rec, srv := newKeepRecorder(t, http.StatusUnauthorized)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	serveOn(t, srv, ln)

	cfg := testConfig("http://"+ln.Addr().String(), 10, "billing")
	d, _ := newDispatcher(t, Options{Config: cfg})
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1", "fp-2")) {
		t.Fatal("enqueue batch 1 failed")
	}
	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-3")) {
		t.Fatal("enqueue batch 2 failed")
	}
	waitForStatus(t, d, "billing", func(s Status) bool { return s.Failed == 3 })

	if rec.count() != 2 {
		t.Fatalf("requests = %d, want exactly one attempt per batch, no retry", rec.count())
	}

	rec.setAnswer(http.StatusAccepted)
	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-4")) {
		t.Fatal("enqueue batch 3 failed")
	}
	waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 1 })
	if rec.count() != 3 {
		t.Fatalf("requests = %d, want the next batch delivered once Keep accepts", rec.count())
	}
}

// TestIntegrationRetryWithBackoff checks that a 500 is retried and the batch
// is delivered exactly once when Keep recovers.
func TestIntegrationRetryWithBackoff(t *testing.T) {
	t.Parallel()
	rec, srv := newKeepRecorder(t, http.StatusAccepted)
	rec.mu.Lock()
	rec.failFirst = 1
	rec.failStatus = http.StatusInternalServerError
	rec.mu.Unlock()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	serveOn(t, srv, ln)

	cfg := testConfig("http://"+ln.Addr().String(), 10, "billing")
	d, _ := newDispatcher(t, Options{
		Config:  cfg,
		Backoff: func(int) time.Duration { return 2 * time.Millisecond },
	})
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1", "fp-2")) {
		t.Fatal("enqueue failed")
	}
	waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 2 && s.Retries == 1 })

	if rec.count() != 2 {
		t.Fatalf("requests = %d, want the 500 then 202 attempt sequence", rec.count())
	}
	first := rec.request(0).body
	second := rec.request(1).body
	if first != second {
		t.Errorf("the retried payload changed:\n%s\n%s", first, second)
	}
}

// TestIntegrationRetryableStatusClassificationThroughRealClient runs the
// retryable 429 and 408 statuses through the real Keep client against the
// emulator: each answer is retried once and the batch is delivered on the
// second request, so the classification survives the real client and not
// only the Retryable table.
func TestIntegrationRetryableStatusClassificationThroughRealClient(t *testing.T) {
	t.Parallel()
	for _, code := range []int{http.StatusTooManyRequests, http.StatusRequestTimeout} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			t.Parallel()
			rec, srv := newKeepRecorder(t, http.StatusAccepted)
			rec.mu.Lock()
			rec.failFirst = 1
			rec.failStatus = code
			rec.mu.Unlock()
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			serveOn(t, srv, ln)

			cfg := testConfig("http://"+ln.Addr().String(), 10, "billing")
			d, _ := newDispatcher(t, Options{
				Config:  cfg,
				Backoff: func(int) time.Duration { return 2 * time.Millisecond },
			})
			d.Start()
			t.Cleanup(cleanupShutdown(d))

			if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1", "fp-2")) {
				t.Fatal("enqueue failed")
			}
			waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 2 && s.Retries == 1 })

			if rec.count() != 2 {
				t.Fatalf("requests = %d, want exactly two: the %d answer then the delivery", rec.count(), code)
			}
			if rec.request(0).body != rec.request(1).body {
				t.Errorf("the retried payload changed:\n%s\n%s", rec.request(0).body, rec.request(1).body)
			}
		})
	}
}

// TestIntegrationKeepDownOverflowThenRecovery checks the outage cycle with a
// real connection refused: the queue fills up to queue_size while the worker
// retries, the overflow batch is dropped with a warning, and when Keep comes
// back the queue drains in order.
func TestIntegrationKeepDownOverflowThenRecovery(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	port := ln.Addr().(*net.TCPAddr).Port
	// Keep down: close the listener, connections to the port are refused.
	if err := ln.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}

	rec, srv := newKeepRecorder(t, http.StatusAccepted)
	cfg := testConfig("http://"+addr, 3, "billing")
	d, logs := newDispatcher(t, Options{
		Config:  cfg,
		Backoff: func(int) time.Duration { return 5 * time.Millisecond },
	})
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1")) {
		t.Fatal("enqueue batch 1 failed")
	}
	// The worker has the head batch in its retry loop: queue depth back to 0.
	waitUntil(t, "the head batch to be popped", func() bool {
		return findStatus(t, d.Statuses(), "billing").QueueDepth == 0
	})

	// Fill the queue to queue_size; the overflow batch is dropped whole.
	for _, fp := range []string{"fp-2", "fp-3", "fp-4"} {
		if !d.Enqueue("billing", batch(state.StatusFiring, fp)) {
			t.Fatalf("enqueue %s failed", fp)
		}
	}
	if d.Enqueue("billing", batch(state.StatusFiring, "fp-5")) {
		t.Error("overflow batch was accepted, want dropped")
	}
	s := findStatus(t, d.Statuses(), "billing")
	if s.Dropped != 1 || s.QueueDepth != 3 || s.Failed != 0 {
		t.Errorf("status during outage = %+v, want one dropped batch, a full queue and nothing failed", s)
	}
	if logs.count(slog.LevelWarn, "event queue is full; dropping the batch") != 1 {
		t.Errorf("queue-full warnings = %d, want 1", logs.count(slog.LevelWarn, "event queue is full; dropping the batch"))
	}

	// Keep comes back on the same port.
	ln2, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatalf("rebind: %v", err)
	}
	serveOn(t, srv, ln2)

	waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 4 && s.QueueDepth == 0 })

	if rec.count() != 4 {
		t.Fatalf("requests = %d, want the drained batches in order (4)", rec.count())
	}
	for i, want := range []string{"fp-1", "fp-2", "fp-3", "fp-4"} {
		if !strings.Contains(rec.request(i).body, want) {
			t.Errorf("request %d carries %s, want %s in order", i+1, rec.request(i).body, want)
		}
	}
}
